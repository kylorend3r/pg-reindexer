use crate::types::IndexFilterType;

// SQL queries used throughout the application
/// Manual VACUUM statements running in the current database. Only this database counts: a vacuum
/// in another database does not lock objects reindexed here. Autovacuum workers report their query
/// as `autovacuum: VACUUM ...`, so they do not match and are ignored on purpose.
pub const GET_ACTIVE_VACUUM: &str = r#"
    SELECT * FROM pg_stat_activity
    WHERE state = 'active'
    AND datname = current_database()
    AND lower(query) LIKE 'vacuum%'
    AND pid != pg_backend_pid();
"#;

/// Long-running client sessions that can stall REINDEX CONCURRENTLY in this database.
/// Parameter $1: minimum transaction age in seconds. Only sessions holding a snapshot or a
/// relation lock are returned: an open transaction with just an XID cannot stall a rebuild.
/// Query text is deliberately not selected (never logged).
pub const GET_LONG_RUNNING_SESSIONS: &str = r#"
    SELECT
        a.pid,
        a.usename::text,
        a.application_name,
        COALESCE(host(a.client_addr), '') AS client_addr,
        COALESCE(a.state, '') AS state,
        EXTRACT(EPOCH FROM (now() - a.xact_start))::bigint AS age_secs
    FROM pg_stat_activity a
    WHERE a.datname = current_database()
      AND a.backend_type = 'client backend'
      AND a.pid <> pg_backend_pid()
      AND a.application_name <> 'reindexer'
      AND a.xact_start IS NOT NULL
      AND now() - a.xact_start > ($1::bigint * interval '1 second')
      AND (
            a.backend_xmin IS NOT NULL
         OR EXISTS (
              SELECT 1 FROM pg_locks l
              WHERE l.pid = a.pid
                AND l.locktype = 'relation'
                AND l.database = a.datid
            )
          )
    ORDER BY a.xact_start
"#;

/// Prepared transactions in this database older than $1 seconds. They keep their locks until
/// someone runs COMMIT PREPARED or ROLLBACK PREPARED; the tool never resolves them.
pub const GET_LONG_PREPARED_TRANSACTIONS: &str = r#"
    SELECT
        gid,
        owner,
        EXTRACT(EPOCH FROM (now() - prepared))::bigint AS age_secs
    FROM pg_prepared_xacts
    WHERE database = current_database()
      AND now() - prepared > ($1::bigint * interval '1 second')
    ORDER BY prepared
"#;

/// True when the current role can see every session in pg_stat_activity
/// (superuser, or member of pg_read_all_stats or pg_monitor).
pub const CHECK_CAN_SEE_ALL_ACTIVITY: &str = r#"
    SELECT
        COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname = current_user), false)
        OR pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER')
        OR pg_has_role(current_user, 'pg_monitor', 'MEMBER')
"#;

/// ANALYZE with SKIP_LOCKED — PostgreSQL 14+
pub const ANALYZE_TABLE_SKIP_LOCKED: &str = r#"ANALYZE (SKIP_LOCKED) "{}"."{}" "#;

/// Plain ANALYZE — fallback for PostgreSQL < 14
pub const ANALYZE_TABLE: &str = r#"ANALYZE "{}"."{}" "#;

/// Identifies the cluster; physical standbys share it with their primary
pub const GET_SYSTEM_IDENTIFIER: &str = "SELECT system_identifier::text FROM pg_control_system()";

/// Invalid indexes on any of the tables named by the pairs ($1 schemas, $2 tables). Used to
/// find what a failed REINDEX CONCURRENTLY left behind on the tables of a plan.
pub const GET_INVALID_INDEXES_ON_TABLES: &str = r#"
    SELECT n.nspname::text, i.relname::text, t.relname::text, am.amname::text
    FROM pg_index x
    JOIN pg_class i     ON i.oid = x.indexrelid
    JOIN pg_class t     ON t.oid = x.indrelid
    JOIN pg_namespace n ON n.oid = t.relnamespace
    JOIN pg_am am       ON am.oid = i.relam
    WHERE NOT x.indisvalid
      AND i.relkind = 'i'
      AND (n.nspname::text, t.relname::text) IN (SELECT * FROM unnest($1::text[], $2::text[]))
    ORDER BY 1, 2
"#;

/// PostgreSQL server version number (for example: 140010 for 14.10)
pub const GET_PG_VERSION_NUM: &str = "SELECT current_setting('server_version_num')::int";

/// Builds the SQL query for fetching indexes based on filters
/// 
/// # Parameters
/// - `has_table_filter`: If true, includes `t.relname = $2` condition
/// - `index_type`: Determines the index type filter (All, Btree, or Constraint)
/// - `order_by_size`: Optional ordering by size: `Some("asc")` for ascending, `Some("desc")` for descending, `None` for default ascending
/// 
/// # Returns
/// The constructed SQL query string
pub fn build_indexes_query(has_table_filter: bool, index_type: IndexFilterType, order_by_size: Option<&str>) -> String {
    // Base query structure (common to all variants)
    let base_query = r#"
        SELECT 
            n.nspname as schema_name,
            t.relname as table_name,
            i.relname as index_name,
            ROUND(pg_relation_size(i.oid)::numeric/(1024*1024*1024), 2) || ' GB' as index_size,
            am.amname as index_type,
            pg_relation_size(i.oid) as size_bytes
        FROM pg_index x
        JOIN pg_class i ON i.oid = x.indexrelid
        JOIN pg_class t ON t.oid = x.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_am am ON am.oid = i.relam
        WHERE n.nspname = $1"#;

    // Build WHERE clause conditions
    let mut conditions = vec!["    AND i.relkind = 'i'".to_string()];
    
    // Add table filter if needed
    if has_table_filter {
        conditions.push("    AND t.relname = $2".to_string());
    }
    
    // Add index type filter
    match index_type {
        IndexFilterType::Btree => {
            conditions.push("    AND x.indisprimary = false".to_string());
            conditions.push("    AND x.indisunique = false".to_string());
            conditions.push("    AND am.amname = 'btree'".to_string());
        }
        IndexFilterType::Constraint => {
            conditions.push("    AND (x.indisprimary = true OR x.indisunique = true)".to_string());
        }
        IndexFilterType::All => {
            conditions.push("    AND x.indisprimary = false".to_string());
            conditions.push("    AND x.indisunique = false".to_string());
        }
    }
    
    // Add size filters with correct parameter positions
    let size_param_start = if has_table_filter { 3 } else { 2 };
    conditions.push(format!(
        "    AND pg_relation_size(i.oid) >= (${}::bigint*1024*1024*1024)",
        size_param_start
    ));
    conditions.push(format!(
        "    AND pg_relation_size(i.oid) < (${}::bigint*1024*1024*1024)",
        size_param_start + 1
    ));
    
    // Build ORDER BY clause based on order_by_size parameter
    let order_clause = match order_by_size {
        Some("asc") => "    ORDER BY pg_relation_size(i.oid) ASC",
        Some("desc") => "    ORDER BY pg_relation_size(i.oid) DESC",
        _ => "    ORDER BY pg_relation_size(i.oid) ASC", // Default to ASC for backward compatibility
    };
    
    // Build final query
    let where_clause = conditions.join("\n");
    format!("{}\n{}\n{};", base_query, where_clause, order_clause)
}

pub const GET_INDEX_SIZE: &str = r#"
    SELECT pg_relation_size(i.oid) as index_size
    FROM pg_index x
    JOIN pg_class i ON i.oid = x.indexrelid
    JOIN pg_class t ON t.oid = x.indrelid
    JOIN pg_namespace n ON n.oid = t.relnamespace
    WHERE n.nspname = $1 AND i.relname = $2
"#;

pub const VALIDATE_INDEX_INTEGRITY: &str = r#"
    SELECT
        c.relname AS index_name,
        t.relname AS table_name,
        i.indisvalid,
        i.indisready,
        i.indislive
    FROM
        pg_class c
    JOIN
        pg_index i ON i.indexrelid = c.oid
    JOIN
        pg_class t ON i.indrelid = t.oid
    JOIN
        pg_namespace n ON n.oid = t.relnamespace
    WHERE
        c.relkind = 'i'
        AND n.nspname = $1
        AND c.relname = $2
"#;

// Get the inactive replication slot count. The name of the slot is not important in this case since it can cause replication lags or problems if reindexing produces a lot of WALs.
pub const GET_INACTIVE_REPLICATION_SLOT_COUNT: &str = r#"
    SELECT COUNT(*) FROM pg_replication_slots WHERE active = false;
"#;

// Get if there is any sync replication connection.
pub const GET_SYNC_REPLICATION_CONNECTION_COUNT: &str = r#"
    SELECT COUNT(*) FROM pg_stat_replication WHERE sync_state = 'sync';
"#;

/// Returns the maximum replication lag in bytes across all connected standbys.
/// Uses pg_wal_lsn_diff(sent_lsn, replay_lsn) which reflects WAL sent but not yet replayed.
/// Returns 0 when there are no replicas or all replay_lsn values are NULL.
pub const GET_MAX_REPLICA_LAG_BYTES: &str = r#"
    SELECT COALESCE(
        MAX(pg_wal_lsn_diff(sent_lsn, replay_lsn)),
        0
    )::bigint
    FROM pg_stat_replication
    WHERE replay_lsn IS NOT NULL
"#;

// Session parameter queries
pub const SET_STATEMENT_TIMEOUT: &str = "SET statement_timeout TO 0";
pub const SET_IDLE_SESSION_TIMEOUT: &str = "SET idle_session_timeout TO 0";
pub const SET_APPLICATION_NAME: &str = "SET application_name TO 'reindexer'";

// Get max_parallel_workers setting
pub const GET_MAX_PARALLEL_WORKERS: &str = "SHOW max_parallel_workers";

// Get bloat ratio for a specific index
/// Estimated bloat percentage of the B-tree index `i`, as a SQL expression (NULL when unknown).
///
/// Compares the pages the index has (`relpages`) with the pages its live entries would need at
/// the index's fillfactor, derived from `reltuples` and the column widths in `pg_stats`. No
/// extension is needed. It is an estimate: deduplicated indexes (PostgreSQL 13+) can be smaller
/// than predicted, which reads as 0.
///
/// NULL means "cannot be estimated": not a B-tree, at most one page, never analyzed, a column
/// without statistics (or statistics this role may not read), or a column of type `name`.
///
/// The surrounding query must alias pg_index as `x`, the index's pg_class row as `i`, the
/// table's as `t`, and the table's pg_namespace row as `n`.
macro_rules! btree_bloat_estimate_sql {
    () => {
        r#"(
        SELECT CASE
            WHEN i.relam = (SELECT oid FROM pg_am WHERE amname = 'btree')
             AND i.relpages > 1
             AND i.reltuples >= 0
             AND count(*) = count(s.avg_width)
             AND NOT bool_or(a.atttypid = 'pg_catalog.name'::regtype)
            THEN GREATEST(0, 100 * (i.relpages - (
                    -- one metapage plus the leaf pages the entries need
                    1 + ceil(i.reltuples::float8 / floor(
                        -- usable bytes per page: block minus page header (24) and B-tree opaque data (16)
                        (current_setting('block_size')::int - 40)
                        * COALESCE((SELECT split_part(o, '=', 2)::int
                                    FROM unnest(i.reloptions) o
                                    WHERE o LIKE 'fillfactor=%'), 90) / 100.0
                        -- bytes per entry: line pointer (4), tuple header (8, or 16 with a null bitmap)
                        -- and the column data aligned to 8 bytes
                        / (4
                           + CASE WHEN max(s.null_frac) > 0 THEN 16 ELSE 8 END
                           + 8 * ceil(sum((1 - s.null_frac) * s.avg_width) / 8.0))
                    ))
                 )) / i.relpages)
        END
        FROM pg_attribute a
        LEFT JOIN pg_stats s
               ON s.schemaname = n.nspname
              -- plain columns use the table's statistics, expression columns the index's own
              AND s.tablename = CASE WHEN x.indkey[a.attnum - 1] = 0 THEN i.relname ELSE t.relname END
              AND s.attname = CASE WHEN x.indkey[a.attnum - 1] = 0 THEN a.attname
                                   ELSE (SELECT ta.attname FROM pg_attribute ta
                                         WHERE ta.attrelid = x.indrelid
                                           AND ta.attnum = x.indkey[a.attnum - 1])
                              END
              AND s.inherited = false
        WHERE a.attrelid = i.oid AND a.attnum > 0
    )"#
    };
}

/// Estimated bloat percentage of one index, identified by schema ($1) and index name ($2).
///
/// Joins pg_index, pg_class and pg_namespace by OID, so the result always describes the named
/// index and its own table, even when other schemas hold objects with the same names and
/// regardless of search_path. Returns no row if the index does not exist, and a NULL value if
/// its bloat cannot be estimated.
pub const GET_INDEX_BLOAT_RATIO: &str = concat!(
    "SELECT round((",
    btree_bloat_estimate_sql!(),
    r#")::numeric, 2)::float8 AS bloat_percentage
    FROM pg_index x
    JOIN pg_class i     ON i.oid = x.indexrelid
    JOIN pg_class t     ON t.oid = x.indrelid
    JOIN pg_namespace n ON n.oid = i.relnamespace
    WHERE n.nspname = $1
      AND i.relname = $2
"#
);

// Get the current temp_file_limit setting
pub const GET_TEMP_FILE_LIMIT: &str =
    "SELECT setting FROM pg_settings WHERE name='temp_file_limit'";

// Check if a schema exists
pub const CHECK_SCHEMA_EXISTS: &str = r#"
    SELECT EXISTS(
        SELECT 1 
        FROM pg_namespace 
        WHERE nspname = $1
    );
"#;

// Check if a table exists in a specific schema
pub const CHECK_TABLE_EXISTS: &str = r#"
    SELECT EXISTS(
        SELECT 1
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname = $1
        AND n.nspname = $2
        AND c.relkind = 'r'
    );
"#;

// Check if a tablespace exists
pub const CHECK_TABLESPACE_EXISTS: &str = r#"
    SELECT EXISTS(
        SELECT 1
        FROM pg_catalog.pg_tablespace
        WHERE spcname = $1
    );
"#;

// Get all user schemas (excluding system schemas and tool-managed schemas)
pub const GET_ALL_USER_SCHEMAS: &str = r#"
    SELECT nspname
    FROM pg_namespace
    WHERE nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast', 'pg_temp_1', 'pg_toast_temp_1', 'reindexer')
    AND nspname NOT LIKE 'pg_temp_%'
    AND nspname NOT LIKE 'pg_toast_temp_%'
    ORDER BY nspname;
"#;

// Check if a table is partitioned (has child partitions)
pub const CHECK_TABLE_IS_PARTITIONED: &str = r#"
    SELECT EXISTS(
        SELECT 1
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname = $1
        AND n.nspname = $2
        AND c.relkind = 'p'
    );
"#;

// Get all partitions of a partitioned table
pub const GET_TABLE_PARTITIONS: &str = r#"
    SELECT
        child_ns.nspname as partition_schema,
        child.relname as partition_name
    FROM pg_inherits i
    JOIN pg_class parent ON parent.oid = i.inhparent
    JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
    JOIN pg_class child ON child.oid = i.inhrelid
    JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
    WHERE parent.relname = $1
    AND parent_ns.nspname = $2
    AND parent.relkind = 'p'
    ORDER BY child.relname;
"#;

// Get indexes for partitioned tables (includes partition indexes)
// This query retrieves indexes from all partitions of a partitioned table
pub const GET_PARTITIONED_TABLE_INDEXES: &str = r#"
    WITH partition_tables AS (
        SELECT
            child_ns.nspname as partition_schema,
            child.relname as partition_name,
            child.oid as partition_oid
        FROM pg_inherits i
        JOIN pg_class parent ON parent.oid = i.inhparent
        JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
        JOIN pg_class child ON child.oid = i.inhrelid
        JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
        WHERE parent.relname = $1
        AND parent_ns.nspname = $2
        AND parent.relkind = 'p'
    )
    SELECT
        pt.partition_schema as schema_name,
        pt.partition_name as table_name,
        i.relname as index_name,
        ROUND(pg_relation_size(i.oid)::numeric/(1024*1024*1024), 2) || ' GB' as index_size,
        am.amname as index_type,
        pg_relation_size(i.oid) as size_bytes,
        $1 as parent_table_name
    FROM partition_tables pt
    JOIN pg_index x ON x.indrelid = pt.partition_oid
    JOIN pg_class i ON i.oid = x.indexrelid
    JOIN pg_am am ON am.oid = i.relam
    WHERE i.relkind = 'i'
    AND x.indisprimary = false
    AND x.indisunique = false
    ORDER BY pt.partition_name, pg_relation_size(i.oid) ASC;
"#;

// Check if any tables in a schema are partitioned
pub const GET_PARTITIONED_TABLES_IN_SCHEMA: &str = r#"
    SELECT
        n.nspname as schema_name,
        c.relname as table_name,
        (SELECT COUNT(*) FROM pg_inherits WHERE inhparent = c.oid) as partition_count
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1
    AND c.relkind = 'p'
    ORDER BY c.relname;
"#;

/// Bulk index metadata query for the plan subcommand (PostgreSQL 16+, for last_idx_scan)
/// Returns per-schema index data including size, scan stats, bloat estimate, and last-scan age.
/// Parameter: $1 = schema name
pub const GET_PLAN_INDEXES: &str = concat!(
    r#"
    SELECT
        n.nspname                                                            AS schema_name,
        t.relname                                                            AS table_name,
        i.relname                                                            AS index_name,
        am.amname                                                            AS index_type,
        pg_relation_size(i.oid)                                              AS size_bytes,
        pg_size_pretty(pg_relation_size(i.oid))                              AS size_pretty,
        COALESCE(s.idx_scan, 0)                                              AS scan_count,
        TO_CHAR(s.last_idx_scan AT TIME ZONE 'UTC',
            'YYYY-MM-DD"T"HH24:MI:SS"Z"')                                   AS last_scan,
        EXTRACT(EPOCH FROM s.last_idx_scan)::bigint                          AS last_idx_scan_epoch,
        ("#,
    btree_bloat_estimate_sql!(),
    r#")::float8                                                              AS estimated_bloat_percent
    FROM pg_index x
    JOIN pg_class i   ON i.oid  = x.indexrelid
    JOIN pg_class t   ON t.oid  = x.indrelid
    JOIN pg_namespace n ON n.oid = t.relnamespace
    JOIN pg_am am     ON am.oid = i.relam
    LEFT JOIN pg_stat_user_indexes s ON s.indexrelid = i.oid
    WHERE n.nspname = $1
      AND i.relkind = 'i'
    ORDER BY i.relname
"#
);

/// Fallback variant for PostgreSQL < 16 which lacks the last_idx_scan column.
/// Identical to GET_PLAN_INDEXES but returns NULL for last_scan and last_idx_scan_epoch.
pub const GET_PLAN_INDEXES_COMPAT: &str = concat!(
    r#"
    SELECT
        n.nspname                                                            AS schema_name,
        t.relname                                                            AS table_name,
        i.relname                                                            AS index_name,
        am.amname                                                            AS index_type,
        pg_relation_size(i.oid)                                              AS size_bytes,
        pg_size_pretty(pg_relation_size(i.oid))                              AS size_pretty,
        COALESCE(s.idx_scan, 0)                                              AS scan_count,
        NULL::text                                                           AS last_scan,
        NULL::bigint                                                         AS last_idx_scan_epoch,
        ("#,
    btree_bloat_estimate_sql!(),
    r#")::float8                                                              AS estimated_bloat_percent
    FROM pg_index x
    JOIN pg_class i   ON i.oid  = x.indexrelid
    JOIN pg_class t   ON t.oid  = x.indrelid
    JOIN pg_namespace n ON n.oid = t.relnamespace
    JOIN pg_am am     ON am.oid = i.relam
    LEFT JOIN pg_stat_user_indexes s ON s.indexrelid = i.oid
    WHERE n.nspname = $1
      AND i.relkind = 'i'
    ORDER BY i.relname
"#
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_check_table_is_partitioned_query_format() {
        // Verify the CHECK_TABLE_IS_PARTITIONED query contains expected elements
        assert!(
            CHECK_TABLE_IS_PARTITIONED.contains("pg_inherits"),
            "Query should use pg_inherits to detect partitioned tables"
        );
        assert!(
            CHECK_TABLE_IS_PARTITIONED.contains("relkind = 'p'"),
            "Query should filter for partitioned tables (relkind = 'p')"
        );
    }

    #[test]
    fn test_get_table_partitions_query_format() {
        // Verify the GET_TABLE_PARTITIONS query contains expected elements
        assert!(
            GET_TABLE_PARTITIONS.contains("pg_inherits"),
            "Query should use pg_inherits to find partitions"
        );
        assert!(
            GET_TABLE_PARTITIONS.contains("partition_schema"),
            "Query should return partition schema"
        );
        assert!(
            GET_TABLE_PARTITIONS.contains("partition_name"),
            "Query should return partition name"
        );
    }

    #[test]
    fn test_get_partitioned_table_indexes_query_format() {
        // Verify the GET_PARTITIONED_TABLE_INDEXES query contains expected elements
        assert!(
            GET_PARTITIONED_TABLE_INDEXES.contains("partition_tables"),
            "Query should use CTE for partition_tables"
        );
        assert!(
            GET_PARTITIONED_TABLE_INDEXES.contains("parent_table_name"),
            "Query should return parent_table_name"
        );
        assert!(
            GET_PARTITIONED_TABLE_INDEXES.contains("size_bytes"),
            "Query should return size_bytes"
        );
    }

    #[test]
    fn test_get_partitioned_tables_in_schema_query_format() {
        // Verify the GET_PARTITIONED_TABLES_IN_SCHEMA query contains expected elements
        assert!(
            GET_PARTITIONED_TABLES_IN_SCHEMA.contains("relkind = 'p'"),
            "Query should filter for partitioned tables"
        );
        assert!(
            GET_PARTITIONED_TABLES_IN_SCHEMA.contains("partition_count"),
            "Query should return partition count"
        );
    }

    #[test]
    fn test_build_indexes_query_ascending_order() {
        let query = build_indexes_query(false, IndexFilterType::Btree, Some("asc"));
        assert!(
            query.contains("ORDER BY pg_relation_size(i.oid) ASC"),
            "Query should contain ASC ordering clause"
        );
        assert!(
            query.contains("size_bytes"),
            "Query should include size_bytes column"
        );
    }

    #[test]
    fn test_build_indexes_query_descending_order() {
        let query = build_indexes_query(false, IndexFilterType::Btree, Some("desc"));
        assert!(
            query.contains("ORDER BY pg_relation_size(i.oid) DESC"),
            "Query should contain DESC ordering clause"
        );
        assert!(
            query.contains("size_bytes"),
            "Query should include size_bytes column"
        );
    }

    #[test]
    fn test_build_indexes_query_default_ordering() {
        let query = build_indexes_query(false, IndexFilterType::Btree, None);
        assert!(
            query.contains("ORDER BY pg_relation_size(i.oid) ASC"),
            "Query should default to ASC ordering"
        );
        assert!(
            query.contains("size_bytes"),
            "Query should include size_bytes column"
        );
    }

    #[test]
    fn test_build_indexes_query_with_table_filter() {
        let query = build_indexes_query(true, IndexFilterType::Btree, Some("asc"));
        assert!(
            query.contains("t.relname = $2"),
            "Query should include table filter when has_table_filter is true"
        );
        assert!(
            query.contains("ORDER BY pg_relation_size(i.oid) ASC"),
            "Query should contain ordering clause"
        );
    }

    #[test]
    fn test_build_indexes_query_includes_size_bytes() {
        // Test that all variants include size_bytes in SELECT
        let variants = vec![
            (false, IndexFilterType::Btree, Some("asc")),
            (false, IndexFilterType::Btree, Some("desc")),
            (false, IndexFilterType::Btree, None),
            (true, IndexFilterType::Constraint, Some("asc")),
            (false, IndexFilterType::All, Some("desc")),
        ];

        for (has_table_filter, index_type, order_by_size) in variants {
            let query = build_indexes_query(has_table_filter, index_type, order_by_size);
            assert!(
                query.contains("pg_relation_size(i.oid) as size_bytes"),
                "Query should include size_bytes column regardless of filters"
            );
        }
    }
}
