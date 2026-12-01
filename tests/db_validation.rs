//! Database integration tests
//! Tests schema/table validation, thread/worker limits, and index selection
//! 
//! These tests require a PostgreSQL instance. Set the following environment variables:
//! - PG_HOST (default: localhost)
//! - PG_PORT (default: 5432)
//! - PG_DATABASE (default: postgres)
//! - PG_USER (default: postgres)
//! - PG_PASSWORD (required)

use anyhow::Result;
use std::sync::Arc;
use tempfile::TempDir;
use tokio_postgres::{Client, NoTls};
use uuid;

/// Helper to create a Logger backed by a tempdir so tests don't leave stray log files
fn create_test_logger() -> (Arc<pg_reindexer::logging::Logger>, TempDir) {
    let temp_dir = TempDir::new().expect("failed to create tempdir for test logger");
    let log_path = temp_dir.path().join("tablespace_test.log");
    let logger = Arc::new(pg_reindexer::logging::Logger::new(
        log_path.to_str().unwrap().to_string(),
        false,
        pg_reindexer::types::LogFormat::Text,
    ));
    (logger, temp_dir)
}

/// Helper to get database connection parameters from environment
fn get_db_config() -> (String, u16, String, String, String) {
    let host = std::env::var("PG_HOST").unwrap_or_else(|_| "localhost".to_string());
    let port = std::env::var("PG_PORT")
        .unwrap_or_else(|_| "5432".to_string())
        .parse::<u16>()
        .unwrap_or(5432);
    let database = std::env::var("PG_DATABASE").unwrap_or_else(|_| "postgres".to_string());
    // For database validation tests, if multiple databases are specified (comma-separated),
    // use only the first one since these tests work with a single database
    let database = database
        .split(',')
        .next()
        .unwrap_or("postgres")
        .trim()
        .to_string();
    let user = std::env::var("PG_USER").unwrap_or_else(|_| "postgres".to_string());
    let password = std::env::var("PG_PASSWORD")
        .expect("PG_PASSWORD environment variable must be set for database tests");

    (host, port, database, user, password)
}

/// Helper to create a test database connection
async fn create_test_connection() -> Result<Client> {
    let (host, port, database, user, password) = get_db_config();
    let connection_string = format!(
        "host={} port={} dbname={} user={} password={}",
        host, port, database, user, password
    );

    let (client, connection) = tokio_postgres::connect(&connection_string, NoTls).await?;

    // Spawn connection task
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("Connection error: {}", e);
        }
    });

    Ok(client)
}

/// Helper to create a test schema
/// Note: PostgreSQL identifiers should be quoted if they contain special characters
async fn create_test_schema(client: &Client, schema_name: &str) -> Result<()> {
    // Use quoted identifier to handle any special characters
    let query = format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", schema_name);
    client.execute(&query, &[]).await?;
    Ok(())
}

/// Helper to drop a test schema
async fn drop_test_schema(client: &Client, schema_name: &str) -> Result<()> {
    // Use quoted identifier to handle any special characters
    let query = format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", schema_name);
    client.execute(&query, &[]).await?;
    Ok(())
}

/// Helper to create a test table with an index
async fn create_test_table_with_index(
    client: &Client,
    schema_name: &str,
    table_name: &str,
    index_name: &str,
) -> Result<()> {
    // Create table with quoted identifiers
    let create_table = format!(
        "CREATE TABLE IF NOT EXISTS \"{}\".\"{}\" (id SERIAL PRIMARY KEY, name VARCHAR(100))",
        schema_name, table_name
    );
    client.execute(&create_table, &[]).await?;

    // Create index with quoted identifiers
    let create_index = format!(
        "CREATE INDEX IF NOT EXISTS \"{}\" ON \"{}\".\"{}\" (name)",
        index_name, schema_name, table_name
    );
    client.execute(&create_index, &[]).await?;

    Ok(())
}

#[tokio::test]
#[ignore] // Ignore by default - requires database connection
async fn test_validate_schema_exists() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));

    // Create test schema
    create_test_schema(&client, &test_schema).await?;

    // Test that schema exists
    let query = "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)";
    let row = client.query_one(query, &[&test_schema]).await?;
    let exists: bool = row.get(0);
    assert!(exists, "Schema should exist");

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_validate_schema_not_exists() -> Result<()> {
    let client = create_test_connection().await?;
    let non_existent_schema = format!("non_existent_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));

    // Test that schema does not exist
    let query = "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)";
    let row = client.query_one(query, &[&non_existent_schema]).await?;
    let exists: bool = row.get(0);
    assert!(!exists, "Schema should not exist");

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_validate_table_exists() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_table = "test_table";

    // Create test schema and table
    create_test_schema(&client, &test_schema).await?;
    create_test_table_with_index(&client, &test_schema, test_table, "test_idx").await?;

    // Test that table exists
    let query = "SELECT EXISTS(
        SELECT 1 FROM information_schema.tables 
        WHERE table_schema = $1 AND table_name = $2
    )";
    let row = client.query_one(query, &[&test_schema, &test_table]).await?;
    let exists: bool = row.get(0);
    assert!(exists, "Table should exist");

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_validate_table_not_exists() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let non_existent_table = "non_existent_table";

    // Create test schema but not table
    create_test_schema(&client, &test_schema).await?;

    // Test that table does not exist
    let query = "SELECT EXISTS(
        SELECT 1 FROM information_schema.tables 
        WHERE table_schema = $1 AND table_name = $2
    )";
    let row = client.query_one(query, &[&test_schema, &non_existent_table]).await?;
    let exists: bool = row.get(0);
    assert!(!exists, "Table should not exist");

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_get_max_parallel_workers() -> Result<()> {
    let client = create_test_connection().await?;

    // Query max_parallel_workers setting
    let query = "SHOW max_parallel_workers";
    let row = client.query_one(query, &[]).await?;
    let max_workers_str: String = row.get(0);
    let max_workers: u64 = max_workers_str.parse()?;

    // Should be a valid positive number
    assert!(max_workers > 0, "max_parallel_workers should be greater than 0");

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_thread_worker_validation_logic() -> Result<()> {
    let client = create_test_connection().await?;

    // Get max_parallel_workers
    let query = "SHOW max_parallel_workers";
    let row = client.query_one(query, &[]).await?;
    let max_workers_str: String = row.get(0);
    let max_parallel_workers: u64 = max_workers_str.parse()?;

    // Test that threads * workers should not exceed max_parallel_workers
    // This is a logic test - we're testing the validation logic, not the actual validation function
    let threads = 2;
    let max_parallel_maintenance_workers = 2;
    let effective_workers = if max_parallel_maintenance_workers == 0 {
        2 // Default PostgreSQL value
    } else {
        max_parallel_maintenance_workers
    };

    let total_workers = threads as u64 * effective_workers;
    
    // This should be less than or equal to max_parallel_workers for a valid configuration
    // We're just testing that we can calculate this correctly
    assert!(
        total_workers <= max_parallel_workers || max_parallel_workers == 0,
        "Total workers calculation should be valid"
    );

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_get_indexes_in_schema() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_table = "test_table";
    let test_index = "test_idx";

    // Create test schema, table, and index
    create_test_schema(&client, &test_schema).await?;
    create_test_table_with_index(&client, &test_schema, test_table, test_index).await?;

    // Query for indexes in the schema
    let query = "
        SELECT 
            schemaname,
            indexname,
            tablename,
            indexdef
        FROM pg_indexes
        WHERE schemaname = $1
        ORDER BY indexname
    ";
    let rows = client.query(query, &[&test_schema]).await?;

    // Should find at least the index we created
    assert!(!rows.is_empty(), "Should find at least one index");
    
    let found_index = rows.iter().any(|row| {
        let index_name: String = row.get(1);
        index_name == test_index
    });
    assert!(found_index, "Should find the test index");

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_index_size_filtering() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_table = "test_table";

    // Create test schema and table
    create_test_schema(&client, &test_schema).await?;
    create_test_table_with_index(&client, &test_schema, test_table, "test_idx").await?;

    // Query index sizes
    let query = "
        SELECT 
            schemaname,
            relname,
            pg_size_pretty(pg_relation_size(indexrelid::regclass)) as size,
            pg_relation_size(indexrelid::regclass) as size_bytes
        FROM pg_stat_user_indexes
        WHERE schemaname = $1
    ";
    let rows = client.query(query, &[&test_schema]).await?;

    // Should be able to query index sizes
    assert!(!rows.is_empty(), "Should find index size information");

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_index_type_filtering() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_table = "test_table";

    // Create test schema and table
    create_test_schema(&client, &test_schema).await?;
    create_test_table_with_index(&client, &test_schema, test_table, "test_idx").await?;

    // Query index types
    let query = "
        SELECT 
            schemaname,
            indexname,
            indexdef
        FROM pg_indexes
        WHERE schemaname = $1
    ";
    let rows = client.query(query, &[&test_schema]).await?;

    // Should find indexes and be able to determine their types
    assert!(!rows.is_empty(), "Should find indexes");

    // Check that we can identify btree indexes (most common)
    for row in &rows {
        let indexdef: String = row.get(2);
        // Most indexes are btree by default
        assert!(
            indexdef.contains("USING btree") || indexdef.contains("btree"),
            "Should be able to identify index type"
        );
    }

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_multiple_schemas_validation() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema1 = format!("test_schema1_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_schema2 = format!("test_schema2_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_schema3 = format!("test_schema3_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));

    // Create multiple test schemas
    create_test_schema(&client, &test_schema1).await?;
    create_test_schema(&client, &test_schema2).await?;
    create_test_schema(&client, &test_schema3).await?;

    // Create tables and indexes in each schema
    create_test_table_with_index(&client, &test_schema1, "table1", "idx1").await?;
    create_test_table_with_index(&client, &test_schema2, "table2", "idx2").await?;
    create_test_table_with_index(&client, &test_schema3, "table3", "idx3").await?;

    // Test that all schemas exist
    let schemas = vec![&test_schema1, &test_schema2, &test_schema3];
    for schema in &schemas {
        let query = "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)";
        let row = client.query_one(query, &[schema]).await?;
        let exists: bool = row.get(0);
        assert!(exists, "Schema {} should exist", schema);
    }

    // Test that we can query indexes from multiple schemas
    let query = "
        SELECT 
            n.nspname as schema_name,
            i.relname as index_name,
            t.relname as table_name
        FROM pg_index x
        JOIN pg_class i ON i.oid = x.indexrelid
        JOIN pg_class t ON t.oid = x.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = ANY($1)
        AND i.relkind = 'i'
        ORDER BY n.nspname, i.relname
    ";
    let rows = client.query(query, &[&schemas]).await?;

    // Should find indexes from all three schemas
    assert!(rows.len() >= 3, "Should find at least 3 indexes (one from each schema)");

    // Verify we have indexes from each schema
    let mut found_schemas = std::collections::HashSet::new();
    for row in &rows {
        let schema_name: String = row.get(0);
        found_schemas.insert(schema_name);
    }

    assert!(found_schemas.contains(&test_schema1), "Should find index from schema 1");
    assert!(found_schemas.contains(&test_schema2), "Should find index from schema 2");
    assert!(found_schemas.contains(&test_schema3), "Should find index from schema 3");

    // Cleanup
    drop_test_schema(&client, &test_schema1).await?;
    drop_test_schema(&client, &test_schema2).await?;
    drop_test_schema(&client, &test_schema3).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_get_indexes_from_multiple_schemas() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema1 = format!("test_schema1_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_schema2 = format!("test_schema2_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));

    // Create test schemas
    create_test_schema(&client, &test_schema1).await?;
    create_test_schema(&client, &test_schema2).await?;

    // Create multiple indexes in each schema
    create_test_table_with_index(&client, &test_schema1, "table1", "idx1_schema1").await?;
    create_test_table_with_index(&client, &test_schema1, "table2", "idx2_schema1").await?;
    create_test_table_with_index(&client, &test_schema2, "table1", "idx1_schema2").await?;
    create_test_table_with_index(&client, &test_schema2, "table2", "idx2_schema2").await?;

    // Query indexes from both schemas using the same pattern as get_indexes_in_schemas
    let query = "
        SELECT 
            n.nspname as schema_name,
            t.relname as table_name,
            i.relname as index_name,
            ROUND(pg_relation_size(i.oid)::numeric/(1024*1024*1024), 2) || ' GB' as index_size,
            am.amname as index_type
        FROM pg_index x
        JOIN pg_class i ON i.oid = x.indexrelid
        JOIN pg_class t ON t.oid = x.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_am am ON am.oid = i.relam
        WHERE n.nspname = ANY($1)
        AND i.relkind = 'i'
        AND x.indisprimary = false
        AND x.indisunique = false
        AND pg_relation_size(i.oid) >= ($2::bigint*1024*1024*1024)
        AND pg_relation_size(i.oid) < ($3::bigint*1024*1024*1024)
        ORDER BY pg_relation_size(i.oid) ASC
    ";
    let schemas = vec![&test_schema1, &test_schema2];
    let rows = client.query(query, &[&schemas, &(0i64), &(1024i64)]).await?;

    // Should find all 4 indexes (2 from each schema)
    assert!(rows.len() >= 4, "Should find at least 4 indexes from both schemas");

    // Verify indexes from both schemas are present
    let mut schema1_count = 0;
    let mut schema2_count = 0;
    for row in &rows {
        let schema_name: String = row.get(0);
        if schema_name == test_schema1 {
            schema1_count += 1;
        } else if schema_name == test_schema2 {
            schema2_count += 1;
        }
    }

    assert!(schema1_count >= 2, "Should find at least 2 indexes from schema 1");
    assert!(schema2_count >= 2, "Should find at least 2 indexes from schema 2");

    // Cleanup
    drop_test_schema(&client, &test_schema1).await?;
    drop_test_schema(&client, &test_schema2).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_multiple_schemas_max_limit() -> Result<()> {
    let client = create_test_connection().await?;
    
    // Test that we can handle multiple schemas (testing with 10 to keep it fast)
    let num_schemas = 10;
    let mut test_schemas = Vec::new();

    // Create multiple test schemas
    for i in 0..num_schemas {
        let schema_name = format!("test_schema_{}_{}", i, uuid::Uuid::new_v4().to_string().replace("-", "_"));
        create_test_schema(&client, &schema_name).await?;
        create_test_table_with_index(&client, &schema_name, "test_table", "test_idx").await?;
        test_schemas.push(schema_name);
    }

    // Verify all schemas exist
    for schema in &test_schemas {
        let query = "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)";
        let row = client.query_one(query, &[schema]).await?;
        let exists: bool = row.get(0);
        assert!(exists, "Schema {} should exist", schema);
    }

    // Query indexes from all schemas
    let query = "
        SELECT 
            n.nspname as schema_name,
            i.relname as index_name
        FROM pg_index x
        JOIN pg_class i ON i.oid = x.indexrelid
        JOIN pg_class t ON t.oid = x.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = ANY($1)
        AND i.relkind = 'i'
    ";
    let rows = client.query(query, &[&test_schemas]).await?;

    // Should find at least one index from each schema
    assert!(rows.len() >= num_schemas, "Should find at least {} indexes (one from each schema)", num_schemas);

    // Verify we have indexes from all schemas
    let mut found_schemas = std::collections::HashSet::new();
    for row in &rows {
        let schema_name: String = row.get(0);
        found_schemas.insert(schema_name);
    }

    for schema in &test_schemas {
        assert!(found_schemas.contains(schema), "Should find index from schema {}", schema);
    }

    // Cleanup
    for schema in &test_schemas {
        drop_test_schema(&client, schema).await?;
    }

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_discover_all_user_schemas() -> Result<()> {
    let client = create_test_connection().await?;
    
    // Create multiple test schemas
    let test_schemas = vec![
        format!("test_discover_schema1_{}", uuid::Uuid::new_v4().to_string().replace("-", "_")),
        format!("test_discover_schema2_{}", uuid::Uuid::new_v4().to_string().replace("-", "_")),
        format!("test_discover_schema3_{}", uuid::Uuid::new_v4().to_string().replace("-", "_")),
    ];

    // Create test schemas
    for schema in &test_schemas {
        create_test_schema(&client, schema).await?;
    }

    // Test schema discovery function
    let discovered_schemas = pg_reindexer::schema::discover_all_user_schemas(&client).await?;

    // Verify that our test schemas are in the discovered list
    for schema in &test_schemas {
        assert!(
            discovered_schemas.contains(schema),
            "Discovered schemas should include {}",
            schema
        );
    }

    // Verify that system schemas are NOT in the discovered list
    let system_schemas = vec!["pg_catalog", "information_schema", "pg_toast"];
    for system_schema in system_schemas {
        assert!(
            !discovered_schemas.contains(&system_schema.to_string()),
            "Discovered schemas should NOT include system schema {}",
            system_schema
        );
    }

    // Verify that reindexer schema is NOT in the discovered list (if it exists)
    if discovered_schemas.contains(&"reindexer".to_string()) {
        // This is okay if reindexer schema was created by previous tests
        // But ideally it should be excluded
    }

    // Cleanup
    for schema in &test_schemas {
        drop_test_schema(&client, schema).await?;
    }

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_discover_all_schemas_finds_indexes() -> Result<()> {
    let client = create_test_connection().await?;
    
    // Create test schemas with indexes
    let test_schemas = vec![
        format!("test_discover_idx1_{}", uuid::Uuid::new_v4().to_string().replace("-", "_")),
        format!("test_discover_idx2_{}", uuid::Uuid::new_v4().to_string().replace("-", "_")),
    ];

    // Create test schemas and tables with indexes
    for schema in &test_schemas {
        create_test_schema(&client, schema).await?;
        create_test_table_with_index(&client, schema, "test_table", "test_idx").await?;
    }

    // Discover all schemas
    let discovered_schemas = pg_reindexer::schema::discover_all_user_schemas(&client).await?;

    // Verify our test schemas are discovered
    for schema in &test_schemas {
        assert!(
            discovered_schemas.contains(schema),
            "Discovered schemas should include {}",
            schema
        );
    }

    // Get indexes from discovered schemas
    let indexes = pg_reindexer::index_operations::get_indexes_in_schemas(
        &client,
        &discovered_schemas.iter()
            .filter(|s| test_schemas.contains(s))
            .cloned()
            .collect::<Vec<_>>(),
        None,
        0,
        1024,
        pg_reindexer::types::IndexFilterType::All,
        None, // No ordering specified
    )
    .await?;

    // Should find at least one index from each test schema
    assert!(
        indexes.len() >= test_schemas.len(),
        "Should find at least {} indexes (one from each test schema)",
        test_schemas.len()
    );

    // Cleanup
    for schema in &test_schemas {
        drop_test_schema(&client, schema).await?;
    }

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_discover_all_schemas_excludes_reindexer_schema() -> Result<()> {
    let client = create_test_connection().await?;
    
    // Ensure reindexer schema exists (it might be created by the tool)
    let create_reindexer_schema = "CREATE SCHEMA IF NOT EXISTS reindexer";
    client.execute(create_reindexer_schema, &[]).await?;

    // Discover all schemas
    let discovered_schemas = pg_reindexer::schema::discover_all_user_schemas(&client).await?;

    // Verify that reindexer schema is NOT in the discovered list
    assert!(
        !discovered_schemas.contains(&"reindexer".to_string()),
        "Discovered schemas should NOT include the reindexer schema"
    );

    Ok(())
}

/// Helper to create a test table with multiple indexes of different sizes
async fn create_test_table_with_multiple_indexes(
    client: &Client,
    schema_name: &str,
    table_name: &str,
) -> Result<()> {
    // Create table with multiple columns for creating different sized indexes
    let create_table = format!(
        "CREATE TABLE IF NOT EXISTS \"{}\".\"{}\" (
            id SERIAL PRIMARY KEY,
            name VARCHAR(100),
            email VARCHAR(255),
            description TEXT,
            created_at TIMESTAMP DEFAULT NOW()
        )",
        schema_name, table_name
    );
    client.execute(&create_table, &[]).await?;

    // Insert some data to make indexes have different sizes
    for i in 1..=100 {
        let insert = format!(
            "INSERT INTO \"{}\".\"{}\" (name, email, description) VALUES ($1, $2, $3)",
            schema_name, table_name
        );
        client
            .execute(
                &insert,
                &[
                    &format!("name_{}", i),
                    &format!("email_{}@example.com", i),
                    &format!("Description for record {}", i),
                ],
            )
            .await?;
    }

    // Create indexes - these will have different sizes based on the data
    // Index on name (smaller)
    let create_idx1 = format!(
        "CREATE INDEX IF NOT EXISTS \"idx_{}_name\" ON \"{}\".\"{}\" (name)",
        table_name, schema_name, table_name
    );
    client.execute(&create_idx1, &[]).await?;

    // Index on email (medium)
    let create_idx2 = format!(
        "CREATE INDEX IF NOT EXISTS \"idx_{}_email\" ON \"{}\".\"{}\" (email)",
        table_name, schema_name, table_name
    );
    client.execute(&create_idx2, &[]).await?;

    // Index on description (larger)
    let create_idx3 = format!(
        "CREATE INDEX IF NOT EXISTS \"idx_{}_description\" ON \"{}\".\"{}\" (description)",
        table_name, schema_name, table_name
    );
    client.execute(&create_idx3, &[]).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_index_ordering_by_size_asc() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_table = "test_table";

    // Create test schema and table with multiple indexes
    create_test_schema(&client, &test_schema).await?;
    create_test_table_with_multiple_indexes(&client, &test_schema, test_table).await?;

    // Get indexes ordered by size ascending
    let indexes = pg_reindexer::index_operations::get_indexes_in_schemas(
        &client,
        &[test_schema.clone()],
        None,
        0,
        1024,
        pg_reindexer::types::IndexFilterType::Btree,
        Some("asc"),
    )
    .await?;

    // Should find at least some indexes
    assert!(!indexes.is_empty(), "Should find indexes");

    // Verify that indexes are ordered by size (ascending)
    let mut previous_size: Option<i64> = None;
    for index in &indexes {
        if let Some(size) = index.size_bytes {
            if let Some(prev) = previous_size {
                assert!(
                    size >= prev,
                    "Indexes should be ordered by size ascending. Index {} has size {} but previous was {}",
                    index.index_name,
                    size,
                    prev
                );
            }
            previous_size = Some(size);
        }
    }

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_index_ordering_by_size_desc() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_table = "test_table";

    // Create test schema and table with multiple indexes
    create_test_schema(&client, &test_schema).await?;
    create_test_table_with_multiple_indexes(&client, &test_schema, test_table).await?;

    // Get indexes ordered by size descending
    let indexes = pg_reindexer::index_operations::get_indexes_in_schemas(
        &client,
        &[test_schema.clone()],
        None,
        0,
        1024,
        pg_reindexer::types::IndexFilterType::Btree,
        Some("desc"),
    )
    .await?;

    // Should find at least some indexes
    assert!(!indexes.is_empty(), "Should find indexes");

    // Verify that indexes are ordered by size (descending)
    let mut previous_size: Option<i64> = None;
    for index in &indexes {
        if let Some(size) = index.size_bytes {
            if let Some(prev) = previous_size {
                assert!(
                    size <= prev,
                    "Indexes should be ordered by size descending. Index {} has size {} but previous was {}",
                    index.index_name,
                    size,
                    prev
                );
            }
            previous_size = Some(size);
        }
    }

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_index_size_bytes_field_populated() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_table = "test_table";

    // Create test schema and table with index
    create_test_schema(&client, &test_schema).await?;
    create_test_table_with_index(&client, &test_schema, test_table, "test_idx").await?;

    // Get indexes without ordering
    let indexes = pg_reindexer::index_operations::get_indexes_in_schemas(
        &client,
        &[test_schema.clone()],
        None,
        0,
        1024,
        pg_reindexer::types::IndexFilterType::Btree,
        None,
    )
    .await?;

    // Should find at least one index
    assert!(!indexes.is_empty(), "Should find at least one index");

    // Verify that size_bytes field is populated for all indexes
    for index in &indexes {
        assert!(
            index.size_bytes.is_some(),
            "Index {} should have size_bytes field populated",
            index.index_name
        );
        assert!(
            index.size_bytes.unwrap() >= 0,
            "Index {} should have non-negative size",
            index.index_name
        );
    }

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_default_ordering_asc() -> Result<()> {
    let client = create_test_connection().await?;
    let test_schema = format!("test_schema_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));
    let test_table = "test_table";

    // Create test schema and table with multiple indexes
    create_test_schema(&client, &test_schema).await?;
    create_test_table_with_multiple_indexes(&client, &test_schema, test_table).await?;

    // Get indexes without specifying ordering (should default to ASC)
    let indexes_no_order = pg_reindexer::index_operations::get_indexes_in_schemas(
        &client,
        &[test_schema.clone()],
        None,
        0,
        1024,
        pg_reindexer::types::IndexFilterType::Btree,
        None,
    )
    .await?;

    // Get indexes with explicit ASC ordering
    let indexes_asc = pg_reindexer::index_operations::get_indexes_in_schemas(
        &client,
        &[test_schema.clone()],
        None,
        0,
        1024,
        pg_reindexer::types::IndexFilterType::Btree,
        Some("asc"),
    )
    .await?;

    // Both should return the same number of indexes
    assert_eq!(
        indexes_no_order.len(),
        indexes_asc.len(),
        "Default ordering and explicit ASC should return same number of indexes"
    );

    // If we have multiple indexes, verify they're in ascending order
    if indexes_no_order.len() > 1 {
        let mut previous_size: Option<i64> = None;
        for index in &indexes_no_order {
            if let Some(size) = index.size_bytes {
                if let Some(prev) = previous_size {
                    assert!(
                        size >= prev,
                        "Default ordering should be ascending. Index {} has size {} but previous was {}",
                        index.index_name,
                        size,
                        prev
                    );
                }
                previous_size = Some(size);
            }
        }
    }

    // Cleanup
    drop_test_schema(&client, &test_schema).await?;

    Ok(())
}

// ============================================================
// Replica lag check tests
// ============================================================

/// Verify the replica lag query runs without error on any server.
/// On a non-replicated server it must return 0.
#[tokio::test]
#[ignore]
async fn test_get_max_replica_lag_bytes_no_standbys() -> Result<()> {
    let client = create_test_connection().await?;

    let lag = pg_reindexer::checks::get_max_replica_lag_bytes(&client).await?;

    // A server with no standbys must report 0 lag
    assert_eq!(
        lag, 0,
        "Expected 0 replica lag on a non-replicated server, got {} bytes",
        lag
    );

    Ok(())
}

/// Verify the result is always non-negative (regardless of replication topology).
#[tokio::test]
#[ignore]
async fn test_get_max_replica_lag_bytes_non_negative() -> Result<()> {
    let client = create_test_connection().await?;

    let lag = pg_reindexer::checks::get_max_replica_lag_bytes(&client).await?;

    assert!(lag >= 0, "Replica lag must be non-negative, got {}", lag);

    Ok(())
}

/// Verify that the throttle condition (lag > threshold) evaluates correctly
/// when current lag is zero (no standbys).
#[tokio::test]
#[ignore]
async fn test_replica_lag_below_threshold_allows_acquisition() -> Result<()> {
    let client = create_test_connection().await?;
    let threshold_bytes: i64 = 1_073_741_824; // 1 GB

    let lag = pg_reindexer::checks::get_max_replica_lag_bytes(&client).await?;

    let should_throttle = lag > threshold_bytes;
    assert!(
        !should_throttle,
        "Lag {} bytes is below threshold {} bytes — acquisition should not be throttled",
        lag, threshold_bytes
    );

    Ok(())
}

/// Verify that the hard-limit comparison logic works correctly:
/// waiting beyond the limit must trigger a stop.
#[tokio::test]
#[ignore]
async fn test_replica_lag_hard_limit_logic() -> Result<()> {
    let client = create_test_connection().await?;
    let hard_limit_secs: u64 = 30;

    // Simulate: worker has been waiting 35 seconds past the hard limit
    let waited_secs: u64 = 35;
    let should_stop = waited_secs >= hard_limit_secs;
    assert!(
        should_stop,
        "After waiting {}s past the {}s hard limit, the worker should stop",
        waited_secs, hard_limit_secs
    );

    // Confirm the lag query still works after the decision (connection healthy)
    let lag = pg_reindexer::checks::get_max_replica_lag_bytes(&client).await?;
    assert!(lag >= 0, "Lag query should succeed, got {}", lag);

    Ok(())
}

/// Verify the function handles repeated calls correctly (connection not consumed).
#[tokio::test]
#[ignore]
async fn test_get_max_replica_lag_bytes_repeated_calls() -> Result<()> {
    let client = create_test_connection().await?;

    for i in 0..5 {
        let lag = pg_reindexer::checks::get_max_replica_lag_bytes(&client)
            .await
            .unwrap_or_else(|e| panic!("Call {} failed: {}", i, e));
        assert!(lag >= 0, "Call {} returned negative lag: {}", i, lag);
    }

    Ok(())
}

// --- tablespace tests ---

#[tokio::test]
#[ignore]
async fn test_tablespace_exists_check_true() -> Result<()> {
    let client = create_test_connection().await?;

    let exists = pg_reindexer::schema::tablespace_exists(&client, "pg_default").await?;
    assert!(exists, "pg_default tablespace should exist");

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_tablespace_exists_check_false() -> Result<()> {
    let client = create_test_connection().await?;
    let bogus_name = format!("nonexistent_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));

    let exists = pg_reindexer::schema::tablespace_exists(&client, &bogus_name).await?;
    assert!(!exists, "Bogus tablespace should not exist");

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_validate_tablespace_none_is_noop() -> Result<()> {
    let client = create_test_connection().await?;
    let (logger, _temp_dir) = create_test_logger();

    let result = pg_reindexer::validation::validate_tablespace(&client, &logger, None).await;
    assert!(result.is_ok(), "validate_tablespace(None) should always succeed");

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_validate_tablespace_existing_passes() -> Result<()> {
    let client = create_test_connection().await?;
    let (logger, _temp_dir) = create_test_logger();

    let result = pg_reindexer::validation::validate_tablespace(&client, &logger, Some("pg_default")).await;
    assert!(result.is_ok(), "validate_tablespace(pg_default) should succeed on PG14+");

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_validate_tablespace_missing_errors() -> Result<()> {
    let client = create_test_connection().await?;
    let (logger, _temp_dir) = create_test_logger();
    let bogus_name = format!("nonexistent_{}", uuid::Uuid::new_v4().to_string().replace("-", "_"));

    let result = pg_reindexer::validation::validate_tablespace(&client, &logger, Some(&bogus_name)).await;
    assert!(result.is_err(), "validate_tablespace(nonexistent) should fail");
    assert!(
        result.unwrap_err().to_string().contains("does not exist"),
        "Error message should mention 'does not exist'"
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// Bloat ratio must come from the named index (K1): two schemas may hold indexes
// with the same name, and the schemas are not on search_path.
// ---------------------------------------------------------------------------

/// Creates `schema.t` with an analyzed index named `index` over `rows` rows. With `bloat`, 90% of
/// the rows are then deleted, so a rebuild would shrink the index by about 90%.
async fn create_index_for_bloat(
    client: &Client,
    schema: &str,
    index: &str,
    rows: i32,
    bloat: bool,
) -> Result<()> {
    client
        .batch_execute(&format!(
            "CREATE SCHEMA \"{schema}\";
             CREATE TABLE \"{schema}\".t (id int, v text);
             INSERT INTO \"{schema}\".t SELECT g, md5(g::text) FROM generate_series(1, {rows}) g;
             CREATE INDEX \"{index}\" ON \"{schema}\".t (id);"
        ))
        .await?;
    if bloat {
        client
            .batch_execute(&format!("DELETE FROM \"{schema}\".t WHERE id % 10 <> 0"))
            .await?;
    }
    // VACUUM cannot share a multi-statement batch
    client.batch_execute(&format!("VACUUM ANALYZE \"{schema}\".t")).await?;
    Ok(())
}

async fn bloat_of(client: &Client, schema: &str, index: &str) -> Result<Option<f64>> {
    pg_reindexer::index_operations::get_index_bloat_ratio(client, schema, index).await
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_bloat_ratio_reads_the_named_schemas_index() -> Result<()> {
    let client = create_test_connection().await?;
    let (a, b, idx) = ("bloat_k1_a", "bloat_k1_b", "idx_bloat_same_name");
    for s in [a, b] {
        drop_test_schema(&client, s).await?;
    }
    create_index_for_bloat(&client, a, idx, 100_000, true).await?;
    create_index_for_bloat(&client, b, idx, 100_000, false).await?;

    let bloated = bloat_of(&client, a, idx).await?;
    let healthy = bloat_of(&client, b, idx).await?;
    for s in [a, b] {
        drop_test_schema(&client, s).await?;
    }

    assert!(bloated.is_some_and(|r| r > 80.0), "90% of rows deleted should read as bloated: {bloated:?}");
    assert!(healthy.is_some_and(|r| r < 10.0), "a fresh index should read as healthy: {healthy:?}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_bloat_estimate_matches_what_a_rebuild_reclaims() -> Result<()> {
    let client = create_test_connection().await?;
    let (schema, idx) = ("bloat_accuracy", "idx_accuracy");
    drop_test_schema(&client, schema).await?;
    create_index_for_bloat(&client, schema, idx, 200_000, true).await?;
    let size_sql = format!("SELECT pg_relation_size('{schema}.{idx}'::regclass)");

    let estimate = bloat_of(&client, schema, idx).await?;
    let before: i64 = client.query_one(&size_sql, &[]).await?.get(0);
    client.batch_execute(&format!("REINDEX INDEX {schema}.{idx}")).await?;
    let after: i64 = client.query_one(&size_sql, &[]).await?.get(0);
    let rebuilt = bloat_of(&client, schema, idx).await?;
    drop_test_schema(&client, schema).await?;

    let reclaimed = 100.0 * (before - after) as f64 / before as f64;
    assert!(
        estimate.is_some_and(|e| (e - reclaimed).abs() < 5.0),
        "estimate {estimate:?} should be close to the {reclaimed:.1}% a rebuild reclaimed"
    );
    assert!(rebuilt.is_some_and(|r| r < 10.0), "after the rebuild: {rebuilt:?}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_bloat_ratio_quoted_dotted_and_expression_indexes() -> Result<()> {
    let client = create_test_connection().await?;
    let (schema, idx) = ("Bloat.Mixed Case", "Idx.Mixed Case");
    drop_test_schema(&client, schema).await?;
    create_index_for_bloat(&client, schema, idx, 50_000, true).await?;
    client
        .batch_execute(&format!("CREATE INDEX expr_idx ON \"{schema}\".t (upper(v))"))
        .await?;
    // Expression statistics exist only after an ANALYZE that follows the CREATE INDEX
    let before_analyze = bloat_of(&client, schema, "expr_idx").await?;
    client.batch_execute(&format!("ANALYZE \"{schema}\".t")).await?;
    let quoted = bloat_of(&client, schema, idx).await?;
    let expression = bloat_of(&client, schema, "expr_idx").await?;
    drop_test_schema(&client, schema).await?;

    assert!(quoted.is_some_and(|r| r > 80.0), "{quoted:?}");
    assert_eq!(before_analyze, None, "no expression statistics yet, so unknown");
    assert!(expression.is_some_and(|r| r < 10.0), "freshly built expression index: {expression:?}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_bloat_ratio_is_unknown_when_it_cannot_be_estimated() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "bloat_unknown";
    drop_test_schema(&client, schema).await?;
    client
        .batch_execute(&format!(
            "CREATE SCHEMA {schema};
             CREATE TABLE {schema}.never_analyzed (id int) WITH (autovacuum_enabled = false);
             INSERT INTO {schema}.never_analyzed SELECT generate_series(1, 20000);
             CREATE INDEX no_stats_idx ON {schema}.never_analyzed (id);
             CREATE INDEX hash_idx ON {schema}.never_analyzed USING hash (id);"
        ))
        .await?;
    let no_stats = bloat_of(&client, schema, "no_stats_idx").await?;
    let hash = bloat_of(&client, schema, "hash_idx").await?;
    drop_test_schema(&client, schema).await?;
    let missing = bloat_of(&client, "public", "no_such_index_for_bloat_test").await?;

    assert_eq!((no_stats, hash, missing), (None, None, None));
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_bloat_threshold_reindexes_only_the_bloated_index() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "bloat_e2e";
    drop_test_schema(&client, schema).await?;
    create_index_for_bloat(&client, schema, "idx_t", 100_000, true).await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE {schema}.healthy (id int);
             INSERT INTO {schema}.healthy SELECT generate_series(1, 100000);
             CREATE INDEX idx_healthy ON {schema}.healthy (id);
             ANALYZE {schema}.healthy;"
        ))
        .await?;
    let bloated_before = index_oid(&client, schema, "t").await?;
    let healthy_before = index_oid(&client, schema, "healthy").await?;

    let run = run_reindexer(schema, &["--reindex-only-bloated", "30"]).await?;

    let bloated_after = index_oid(&client, schema, "t").await?;
    let healthy_after = index_oid(&client, schema, "healthy").await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(run.code, Some(0), "log:\n{}", run.log);
    assert_ne!(bloated_before, bloated_after, "bloated index must be rebuilt; log:\n{}", run.log);
    assert_eq!(healthy_before, healthy_after, "healthy index must be left alone; log:\n{}", run.log);
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_reports_estimated_bloat() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "bloat_plan";
    drop_test_schema(&client, schema).await?;
    create_index_for_bloat(&client, schema, "idx_t", 100_000, true).await?;
    client
        .batch_execute(&format!("CREATE INDEX hash_idx ON {schema}.t USING hash (id)"))
        .await?;

    let (host, port, database, user, password) = get_db_config();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_pg-reindexer"))
        .args(["plan", "--host", &host, "--port", &port.to_string(), "--database", &database])
        .args(["--username", &user, "--schema", schema])
        .env("PG_PASSWORD", &password)
        .output()?;
    drop_test_schema(&client, schema).await?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let plan: serde_json::Value = serde_json::from_str(&stdout[stdout.find('[').unwrap_or(0)..])?;
    let entry = |name: &str| {
        plan.as_array()
            .and_then(|a| a.iter().find(|e| e["index_name"] == name))
            .cloned()
            .unwrap_or_default()
    };
    assert!(entry("idx_t")["estimated_bloat_percent"].as_f64().is_some_and(|b| b > 80.0), "{stdout}");
    assert!(entry("hash_idx")["estimated_bloat_percent"].is_null(), "{stdout}");
    assert_eq!(entry("idx_t")["rank"], 1, "the bloated index ranks first; {stdout}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Active-vacuum check (K2): only a manual VACUUM in the database being reindexed
// counts. A vacuum in another database does not block REINDEX here.
// ---------------------------------------------------------------------------

/// Connection string for the test server, with the database name replaced by `dbname`.
fn connection_string_for(dbname: &str) -> String {
    let (host, port, _database, user, password) = get_db_config();
    format!(
        "host={} port={} dbname={} user={} password={}",
        host, port, dbname, user, password
    )
}

/// Connects to `dbname` and returns the client; the connection task runs in the background.
async fn connect_to(dbname: &str) -> Result<Client> {
    let (client, connection) = tokio_postgres::connect(&connection_string_for(dbname), NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

/// Starts a `VACUUM` on `schema.table` in `dbname` that waits on a lock held for a few seconds,
/// so the vacuum stays visible in pg_stat_activity as an active `VACUUM` statement.
/// Returns the join handles for the lock holder and the vacuum.
async fn start_blocked_vacuum(
    dbname: &str,
    schema: &str,
    table: &str,
) -> Result<(tokio::task::JoinHandle<()>, tokio::task::JoinHandle<()>)> {
    let setup = connect_to(dbname).await?;
    setup
        .batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS \"{schema}\";
             DROP TABLE IF EXISTS \"{schema}\".\"{table}\";
             CREATE TABLE \"{schema}\".\"{table}\" (id int);
             INSERT INTO \"{schema}\".\"{table}\" SELECT generate_series(1, 1000);"
        ))
        .await?;

    let holder = connect_to(dbname).await?;
    let lock_sql = format!(
        "BEGIN; LOCK TABLE \"{schema}\".\"{table}\" IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(6); COMMIT;"
    );
    let holder_task = tokio::spawn(async move {
        let _ = holder.batch_execute(&lock_sql).await;
    });

    // Let the lock be taken before the vacuum starts
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;

    let vacuumer = connect_to(dbname).await?;
    let vacuum_sql = format!("VACUUM \"{schema}\".\"{table}\"");
    let vacuum_task = tokio::spawn(async move {
        let _ = vacuumer.batch_execute(&vacuum_sql).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    Ok((holder_task, vacuum_task))
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_active_vacuum_detects_manual_vacuum_in_same_database() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    let (holder, vacuum) = start_blocked_vacuum(&database, "vac_same_db", "t").await?;

    let detected = pg_reindexer::checks::get_active_vacuum(&client).await;

    holder.await?;
    vacuum.await?;
    drop_test_schema(&client, "vac_same_db").await?;

    assert!(detected?, "a manual VACUUM in the reindexed database must be reported");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_active_vacuum_ignores_vacuum_in_another_database() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let other = "reindexer_vac_other_db";
    let client = create_test_connection().await?;
    client
        .execute(&format!("DROP DATABASE IF EXISTS \"{other}\" WITH (FORCE)"), &[])
        .await?;
    client.execute(&format!("CREATE DATABASE \"{other}\""), &[]).await?;

    let (holder, vacuum) = start_blocked_vacuum(other, "vac_other_db", "t").await?;

    // Checked from a session connected to the database that would be reindexed
    let reindexed_db = connect_to(&database).await?;
    let detected = pg_reindexer::checks::get_active_vacuum(&reindexed_db).await;

    holder.await?;
    vacuum.await?;
    client
        .execute(&format!("DROP DATABASE IF EXISTS \"{other}\" WITH (FORCE)"), &[])
        .await?;

    assert!(!detected?, "a VACUUM running in another database must not block this run");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_active_vacuum_false_when_nothing_vacuums() -> Result<()> {
    let client = create_test_connection().await?;
    assert!(!pg_reindexer::checks::get_active_vacuum(&client).await?);
    Ok(())
}

// ---------------------------------------------------------------------------
// Long-transaction blocking rule (spike for the long-transaction check).
// Which open transactions make REINDEX INDEX CONCURRENTLY wait? Measured on PG16.
// Timing-based: each holder is kept open for 4 seconds, so margins are generous.
// Run with --test-threads=1 (REINDEX CONCURRENTLY waits for every older snapshot).
// ---------------------------------------------------------------------------

/// Opens a session, runs `setup` (may leave a transaction open), keeps it idle for `hold_secs`,
/// then runs `finish` (for example COMMIT or ROLLBACK PREPARED). Returns a handle to await.
async fn hold_open(
    dbname: &str,
    setup: &'static str,
    hold_secs: u64,
    finish: &'static str,
) -> Result<tokio::task::JoinHandle<()>> {
    let client = connect_to(dbname).await?;
    let handle = tokio::spawn(async move {
        let _ = client.batch_execute(setup).await;
        tokio::time::sleep(std::time::Duration::from_secs(hold_secs)).await;
        let _ = client.batch_execute(finish).await;
    });
    // Let the holder take its snapshot / locks before the rebuild starts
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    Ok(handle)
}

/// Creates `schema.table` with 20,000 rows and an index `idx_<table>` and `other` table.
async fn create_rebuild_target(client: &Client, schema: &str, table: &str) -> Result<()> {
    client
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;
             CREATE SCHEMA \"{schema}\";
             CREATE TABLE \"{schema}\".\"{table}\" (id int, v text);
             INSERT INTO \"{schema}\".\"{table}\" SELECT g, md5(g::text) FROM generate_series(1, 20000) g;
             CREATE INDEX \"idx_{table}\" ON \"{schema}\".\"{table}\" (id);
             CREATE TABLE \"{schema}\".other (id int);"
        ))
        .await?;
    Ok(())
}

/// Runs `REINDEX INDEX CONCURRENTLY` with a statement timeout; returns elapsed seconds and the result.
async fn timed_reindex(client: &Client, schema: &str, table: &str, timeout_secs: u64) -> (f64, bool) {
    client
        .batch_execute(&format!("SET statement_timeout = '{}s'", timeout_secs))
        .await
        .unwrap();
    let start = std::time::Instant::now();
    let ok = client
        .batch_execute(&format!("REINDEX INDEX CONCURRENTLY \"{schema}\".\"idx_{table}\""))
        .await
        .is_ok();
    (start.elapsed().as_secs_f64(), ok)
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_rr_snapshot_in_same_db_blocks_rebuild() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_rr", "t").await?;
    let holder = hold_open(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_rr.t;",
        4,
        "COMMIT",
    )
    .await?;
    let (elapsed, ok) = timed_reindex(&client, "lt_rr", "t", 30).await;
    holder.await?;
    drop_test_schema(&client, "lt_rr").await?;
    assert!(ok && elapsed >= 2.5, "REINDEX should wait for the snapshot (elapsed {elapsed:.2}s, ok {ok})");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_xid_only_does_not_block_rebuild() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_xid", "t").await?;
    let holder = hold_open(
        &database,
        "BEGIN; INSERT INTO lt_xid.other VALUES (1);",
        4,
        "COMMIT",
    )
    .await?;
    let (elapsed, ok) = timed_reindex(&client, "lt_xid", "t", 30).await;
    holder.await?;
    drop_test_schema(&client, "lt_xid").await?;
    assert!(ok && elapsed < 2.0, "an open transaction with only an XID must not block (elapsed {elapsed:.2}s)");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_other_database_does_not_block_rebuild() -> Result<()> {
    let other = "reindexer_lt_other_db";
    let client = create_test_connection().await?;
    client.execute(&format!("DROP DATABASE IF EXISTS \"{other}\" WITH (FORCE)"), &[]).await?;
    client.execute(&format!("CREATE DATABASE \"{other}\""), &[]).await?;
    create_rebuild_target(&client, "lt_db", "t").await?;
    let holder = hold_open(
        other,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;",
        4,
        "COMMIT",
    )
    .await?;
    let (elapsed, ok) = timed_reindex(&client, "lt_db", "t", 30).await;
    holder.await?;
    drop_test_schema(&client, "lt_db").await?;
    client.execute(&format!("DROP DATABASE IF EXISTS \"{other}\" WITH (FORCE)"), &[]).await?;
    assert!(ok && elapsed < 2.0, "a snapshot in another database must not block (elapsed {elapsed:.2}s)");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_prepared_with_table_lock_blocks_until_resolved() -> Result<()> {
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_prep", "t").await?;
    client
        .batch_execute("BEGIN; LOCK TABLE lt_prep.t IN SHARE MODE; PREPARE TRANSACTION 'lt_prep_gid';")
        .await?;

    // Blocked while the prepared transaction is unresolved: the statement times out
    let (blocked_for, ok_blocked) = timed_reindex(&client, "lt_prep", "t", 3).await;
    client.batch_execute("ROLLBACK PREPARED 'lt_prep_gid'").await?;
    let (_, ok_after) = timed_reindex(&client, "lt_prep", "t", 30).await;

    drop_test_schema(&client, "lt_prep").await?;
    assert!(!ok_blocked && blocked_for >= 2.5, "prepared xact with a table lock must block (elapsed {blocked_for:.2}s)");
    assert!(ok_after, "REINDEX should succeed after ROLLBACK PREPARED");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_prepared_on_other_table_does_not_block() -> Result<()> {
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_prep2", "t").await?;
    client
        .batch_execute("BEGIN; INSERT INTO lt_prep2.other VALUES (1); PREPARE TRANSACTION 'lt_prep2_gid';")
        .await?;
    let (elapsed, ok) = timed_reindex(&client, "lt_prep2", "t", 30).await;
    client.batch_execute("ROLLBACK PREPARED 'lt_prep2_gid'").await?;
    drop_test_schema(&client, "lt_prep2").await?;
    assert!(ok && elapsed < 2.0, "prepared xact on another table must not block (elapsed {elapsed:.2}s)");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_read_committed_table_lock_blocks_rebuild() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_rc", "t").await?;
    // READ COMMITTED, one statement on the table, then idle: no snapshot kept, but the lock is held
    let holder = hold_open(&database, "BEGIN; SELECT count(*) FROM lt_rc.t;", 4, "COMMIT").await?;
    let (elapsed, ok) = timed_reindex(&client, "lt_rc", "t", 30).await;
    holder.await?;
    drop_test_schema(&client, "lt_rc").await?;
    assert!(ok && elapsed >= 2.5, "a relation lock on the table must block (elapsed {elapsed:.2}s)");
    Ok(())
}

// ---------------------------------------------------------------------------
/// Like `hold_open`, but waits until the holder's transaction is older than the 2-second
/// threshold these tests use, so the check sees it when the binary starts.
async fn hold_open_aged(
    dbname: &str,
    setup: &'static str,
    hold_secs: u64,
    finish: &'static str,
) -> Result<tokio::task::JoinHandle<()>> {
    let handle = hold_open(dbname, setup, hold_secs, finish).await?;
    tokio::time::sleep(std::time::Duration::from_millis(2000)).await;
    Ok(handle)
}

// Long-running transaction check, end to end through the binary.
// Holders keep a transaction open; the binary runs on a blocking thread so the holder
// task keeps running. Timing margins are generous; run with --test-threads=1.
// ---------------------------------------------------------------------------

struct RunOutcome {
    code: Option<i32>,
    log: String,
}

/// Runs the pg-reindexer binary against the test server on `schema` with `extra` arguments.
fn run_reindexer_blocking(schema: String, extra: Vec<String>, log_path: std::path::PathBuf) -> RunOutcome {
    let (host, port, database, user, password) = get_db_config();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_pg-reindexer"))
        .args(["--host", &host, "--port", &port.to_string(), "--database", &database])
        .args(["--username", &user, "--schema", &schema, "--threads", "1"])
        .args(["--log-file", log_path.to_str().unwrap()])
        .args(&extra)
        .env("PG_PASSWORD", &password)
        .output()
        .expect("failed to run pg-reindexer");
    RunOutcome {
        code: output.status.code(),
        log: std::fs::read_to_string(&log_path).unwrap_or_default(),
    }
}

async fn run_reindexer(schema: &str, extra: &[&str]) -> Result<RunOutcome> {
    let dir = tempfile::TempDir::new()?;
    let log_path = dir.path().join("long_txn.log");
    let schema = schema.to_string();
    let extra: Vec<String> = extra.iter().map(|s| s.to_string()).collect();
    let outcome = tokio::task::spawn_blocking(move || run_reindexer_blocking(schema, extra, log_path)).await?;
    Ok(outcome)
}

/// OID of `schema.idx_<table>`; it changes when REINDEX CONCURRENTLY rebuilds the index.
async fn index_oid(client: &Client, schema: &str, table: &str) -> Result<u32> {
    let row = client
        .query_one(
            "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema, &format!("idx_{table}")],
        )
        .await?;
    Ok(row.get(0))
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_wait_gives_up_and_exits_3() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_e2e_wait", "t").await?;
    let before = index_oid(&client, "lt_e2e_wait", "t").await?;
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_wait.t;",
        12,
        "COMMIT",
    )
    .await?;
    let run = run_reindexer(
        "lt_e2e_wait",
        &["--max-transaction-age-seconds", "2", "--long-transaction-wait-secs", "4"],
    )
    .await?;
    holder.await?;
    let after = index_oid(&client, "lt_e2e_wait", "t").await?;
    drop_test_schema(&client, "lt_e2e_wait").await?;

    assert_eq!(run.code, Some(3), "wait that gives up must exit 3; log:\n{}", run.log);
    assert!(run.log.contains("Long-running transactions block the rebuild"), "log:\n{}", run.log);
    assert!(run.log.contains("session pid="), "offenders are listed; log:\n{}", run.log);
    assert!(!run.log.contains("select count"), "query text must never be logged; log:\n{}", run.log);
    assert_eq!(before, after, "index must not be rebuilt when the run gives up");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_wait_resumes_when_transaction_ends() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_e2e_resume", "t").await?;
    let before = index_oid(&client, "lt_e2e_resume", "t").await?;
    // Holder ends about 8 s after it started, well inside the 30 s wait limit
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_resume.t;",
        6,
        "COMMIT",
    )
    .await?;
    let run = run_reindexer(
        "lt_e2e_resume",
        &["--max-transaction-age-seconds", "2", "--long-transaction-wait-secs", "30"],
    )
    .await?;
    holder.await?;
    let after = index_oid(&client, "lt_e2e_resume", "t").await?;
    drop_test_schema(&client, "lt_e2e_resume").await?;

    assert_eq!(run.code, Some(0), "run must finish once the transaction ends; log:\n{}", run.log);
    assert!(run.log.contains("waiting for them to end"), "log:\n{}", run.log);
    assert_ne!(before, after, "index must be rebuilt after the wait");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_abort_refuses_to_start() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_e2e_abort", "t").await?;
    let before = index_oid(&client, "lt_e2e_abort", "t").await?;
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_abort.t;",
        8,
        "COMMIT",
    )
    .await?;
    let run = run_reindexer("lt_e2e_abort", &["--max-transaction-age-seconds", "2", "--long-transaction-action", "abort"]).await?;
    holder.await?;
    let after = index_oid(&client, "lt_e2e_abort", "t").await?;
    drop_test_schema(&client, "lt_e2e_abort").await?;

    assert_eq!(run.code, Some(3), "abort must exit 3; log:\n{}", run.log);
    assert_eq!(before, after, "abort must not rebuild anything");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_warn_logs_and_continues() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_e2e_warn", "t").await?;
    let before = index_oid(&client, "lt_e2e_warn", "t").await?;
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_warn.t;",
        4,
        "COMMIT",
    )
    .await?;
    let run = run_reindexer("lt_e2e_warn", &["--max-transaction-age-seconds", "2", "--long-transaction-action", "warn"]).await?;
    holder.await?;
    let after = index_oid(&client, "lt_e2e_warn", "t").await?;
    drop_test_schema(&client, "lt_e2e_warn").await?;

    assert_eq!(run.code, Some(0), "warn must not stop the run; log:\n{}", run.log);
    assert!(run.log.contains("Long-running transaction: session pid="), "log:\n{}", run.log);
    assert_ne!(before, after, "index must be rebuilt");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_zero_disables_the_check() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_e2e_off", "t").await?;
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_off.t;",
        4,
        "COMMIT",
    )
    .await?;
    let run = run_reindexer("lt_e2e_off", &["--max-transaction-age-seconds", "0"]).await?;
    holder.await?;
    drop_test_schema(&client, "lt_e2e_off").await?;

    assert_eq!(run.code, Some(0), "log:\n{}", run.log);
    assert!(!run.log.contains("Long-running transaction"), "check off: nothing reported; log:\n{}", run.log);
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_prepared_transaction_is_reported_and_aborts() -> Result<()> {
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_e2e_prep", "t").await?;
    let before = index_oid(&client, "lt_e2e_prep", "t").await?;
    client
        .batch_execute("BEGIN; LOCK TABLE lt_e2e_prep.t IN SHARE MODE; PREPARE TRANSACTION 'lt_e2e_gid';")
        .await?;
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;

    let run = run_reindexer("lt_e2e_prep", &["--max-transaction-age-seconds", "2", "--long-transaction-action", "abort"]).await?;
    client.batch_execute("ROLLBACK PREPARED 'lt_e2e_gid'").await?;
    let after = index_oid(&client, "lt_e2e_prep", "t").await?;
    drop_test_schema(&client, "lt_e2e_prep").await?;

    assert_eq!(run.code, Some(3), "log:\n{}", run.log);
    assert!(run.log.contains("prepared transaction gid=lt_e2e_gid"), "log:\n{}", run.log);
    assert_eq!(before, after);
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_dry_run_reports_without_reindexing() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_e2e_dry", "t").await?;
    let before = index_oid(&client, "lt_e2e_dry", "t").await?;
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_dry.t;",
        4,
        "COMMIT",
    )
    .await?;
    let run = run_reindexer("lt_e2e_dry", &["--dry-run", "--max-transaction-age-seconds", "2"]).await?;
    holder.await?;
    let after = index_oid(&client, "lt_e2e_dry", "t").await?;
    drop_test_schema(&client, "lt_e2e_dry").await?;

    assert_eq!(run.code, Some(0), "log:\n{}", run.log);
    assert!(run.log.contains("a real run would wait up to 60s"), "log:\n{}", run.log);
    assert!(run.log.contains("session pid="), "log:\n{}", run.log);
    assert_eq!(before, after, "dry run must not reindex");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md) and CREATEROLE
async fn test_long_txn_limited_role_is_unobservable_not_clean() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let admin = create_test_connection().await?;
    create_rebuild_target(&admin, "lt_e2e_priv", "t").await?;
    admin
        .batch_execute(
            "DROP ROLE IF EXISTS lt_limited;
             CREATE ROLE lt_limited LOGIN PASSWORD 'lt_limited_pw';
             GRANT USAGE ON SCHEMA lt_e2e_priv TO lt_limited;
             GRANT SELECT ON ALL TABLES IN SCHEMA lt_e2e_priv TO lt_limited;",
        )
        .await?;
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_priv.t;",
        4,
        "COMMIT",
    )
    .await?;

    let dir = tempfile::TempDir::new()?;
    let log_path = dir.path().join("priv.log");
    let (host, port, _db, _u, _p) = get_db_config();
    let log_for_thread = log_path.clone();
    let run = tokio::task::spawn_blocking(move || {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_pg-reindexer"))
            .args(["--host", &host, "--port", &port.to_string(), "--database", &database])
            .args(["--username", "lt_limited", "--schema", "lt_e2e_priv", "--threads", "1", "--dry-run"])
            .args(["--max-transaction-age-seconds", "2", "--log-file", log_for_thread.to_str().unwrap()])
            .env("PG_PASSWORD", "lt_limited_pw")
            .output()
            .expect("failed to run pg-reindexer");
        (output.status.code(), String::from_utf8_lossy(&output.stdout).to_string() + &String::from_utf8_lossy(&output.stderr))
    })
    .await?;
    holder.await?;
    let log = std::fs::read_to_string(&log_path).unwrap_or_default();

    admin.batch_execute("DROP OWNED BY lt_limited; DROP ROLE IF EXISTS lt_limited;").await?;
    drop_test_schema(&admin, "lt_e2e_priv").await?;

    let combined = format!("{}\n{}", run.1, log);
    assert_eq!(run.0, Some(0), "output:\n{combined}");
    assert!(combined.contains("not visible to this role"), "unobservable must be reported; output:\n{combined}");
    assert!(!combined.contains("no transaction older than"), "must never report a clean bill of health; output:\n{combined}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md) and CREATEROLE
async fn test_long_txn_pg_monitor_role_sees_other_sessions() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let admin = create_test_connection().await?;
    create_rebuild_target(&admin, "lt_e2e_mon", "t").await?;
    admin
        .batch_execute(
            "DROP ROLE IF EXISTS lt_monitor;
             CREATE ROLE lt_monitor LOGIN PASSWORD 'lt_monitor_pw';
             GRANT pg_monitor TO lt_monitor;
             GRANT USAGE ON SCHEMA lt_e2e_mon TO lt_monitor;
             GRANT SELECT ON ALL TABLES IN SCHEMA lt_e2e_mon TO lt_monitor;",
        )
        .await?;
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_mon.t;",
        4,
        "COMMIT",
    )
    .await?;

    let dir = tempfile::TempDir::new()?;
    let log_path = dir.path().join("mon.log");
    let (host, port, _db, _u, _p) = get_db_config();
    let log_for_thread = log_path.clone();
    let run = tokio::task::spawn_blocking(move || {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_pg-reindexer"))
            .args(["--host", &host, "--port", &port.to_string(), "--database", &database])
            .args(["--username", "lt_monitor", "--schema", "lt_e2e_mon", "--threads", "1", "--dry-run"])
            .args(["--max-transaction-age-seconds", "2", "--log-file", log_for_thread.to_str().unwrap()])
            .env("PG_PASSWORD", "lt_monitor_pw")
            .output()
            .expect("failed to run pg-reindexer");
        (output.status.code(), String::from_utf8_lossy(&output.stdout).to_string() + &String::from_utf8_lossy(&output.stderr))
    })
    .await?;
    holder.await?;
    let log = std::fs::read_to_string(&log_path).unwrap_or_default();

    admin.batch_execute("DROP OWNED BY lt_monitor; DROP ROLE IF EXISTS lt_monitor;").await?;
    drop_test_schema(&admin, "lt_e2e_mon").await?;

    let combined = format!("{}\n{}", run.1, log);
    assert_eq!(run.0, Some(0), "output:\n{combined}");
    assert!(combined.contains("session pid="), "pg_monitor must see the other user's session; output:\n{combined}");
    assert!(!combined.contains("not visible to this role"), "output:\n{combined}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_long_txn_sigint_while_waiting_stops_promptly() -> Result<()> {
    let (_, _, database, _, _) = get_db_config();
    let client = create_test_connection().await?;
    create_rebuild_target(&client, "lt_e2e_sig", "t").await?;
    let before = index_oid(&client, "lt_e2e_sig", "t").await?;
    // Holder stays open far longer than the test; the default 60 s wait limit would not be reached
    let holder = hold_open_aged(
        &database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM lt_e2e_sig.t;",
        40,
        "COMMIT",
    )
    .await?;

    let dir = tempfile::TempDir::new()?;
    let log_path = dir.path().join("sig.log");
    let (host, port, _db, user, password) = get_db_config();
    let started = std::time::Instant::now();
    let elapsed_after_signal = tokio::task::spawn_blocking(move || {
        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_pg-reindexer"))
            .args(["--host", &host, "--port", &port.to_string(), "--database", &database])
            .args(["--username", &user, "--schema", "lt_e2e_sig", "--threads", "1"])
            .args(["--max-transaction-age-seconds", "2", "--log-file", log_path.to_str().unwrap()])
            .env("PG_PASSWORD", &password)
            .spawn()
            .expect("failed to run pg-reindexer");
        std::thread::sleep(std::time::Duration::from_secs(4));
        let _ = std::process::Command::new("kill").args(["-INT", &child.id().to_string()]).status();
        let signalled = std::time::Instant::now();
        loop {
            if child.try_wait().ok().flatten().is_some() {
                return signalled.elapsed().as_secs_f64();
            }
            if signalled.elapsed().as_secs() > 20 {
                let _ = child.kill();
                return f64::INFINITY;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
    })
    .await?;
    holder.await?;
    let after = index_oid(&client, "lt_e2e_sig", "t").await?;
    drop_test_schema(&client, "lt_e2e_sig").await?;

    assert!(elapsed_after_signal < 15.0, "SIGINT while waiting must stop promptly (took {elapsed_after_signal:.1}s)");
    assert_eq!(before, after, "nothing may be rebuilt after the interrupt (total {:?})", started.elapsed());
    Ok(())
}

// ---------------------------------------------------------------------------
// Dry run must change nothing and preview what a real run would do; indexes are
// processed in the requested order. All run the binary with one thread.
// ---------------------------------------------------------------------------

/// `schema` with one table per entry of `rows`, each with an index `idx_<position>`.
/// Names are in an order unrelated to size, so name order cannot pass an ordering test.
async fn create_sized_indexes(client: &Client, schema: &str, rows: &[i32]) -> Result<()> {
    drop_test_schema(client, schema).await?;
    create_test_schema(client, schema).await?;
    for (i, n) in rows.iter().enumerate() {
        client
            .batch_execute(&format!(
                "CREATE TABLE {schema}.t{i} AS SELECT g AS id FROM generate_series(1, {n}) g;
                 CREATE INDEX idx_{i} ON {schema}.t{i} (id);"
            ))
            .await?;
    }
    Ok(())
}

/// Every column of every saved resume row of `schema`, as text
async fn saved_state(client: &Client, schema: &str) -> Result<Vec<String>> {
    Ok(client
        .query(
            "SELECT s::text FROM reindexer.reindex_state s WHERE schema_name = $1 ORDER BY index_name",
            &[&schema],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect())
}

/// Replaces the saved resume rows of `schema` with `(index, state)`, inserted in the given order
async fn seed_state(client: &Client, schema: &str, rows: &[(&str, &str)]) -> Result<()> {
    client
        .execute("DELETE FROM reindexer.reindex_state WHERE schema_name = $1", &[&schema])
        .await?;
    for (index, state) in rows {
        let table = index.replace("idx_", "t");
        client
            .execute(
                "INSERT INTO reindexer.reindex_state (schema_name, table_name, index_name, index_type, state, session_id)
                 VALUES ($1, $2, $3, 'btree', $4, 'earlier-session')",
                &[&schema, &table, index, state],
            )
            .await?;
    }
    Ok(())
}

/// Creates the tool's own tables by running once against an empty schema
async fn ensure_tool_tables(client: &Client) -> Result<()> {
    let schema = "dry_bootstrap";
    create_sized_indexes(client, schema, &[10]).await?;
    let run = run_reindexer(schema, &[]).await?;
    assert_eq!(run.code, Some(0), "{}", run.log);
    drop_test_schema(client, schema).await?;
    Ok(())
}

/// Index names in the SQL a dry run says it would execute
fn previewed(log: &str) -> Vec<String> {
    log.lines()
        .filter(|l| l.contains("] REINDEX "))
        .filter_map(|l| l.rsplit('"').nth(1).map(str::to_string))
        .collect()
}

/// Index names in the order workers picked them up
fn processed(log: &str, schema: &str) -> Vec<String> {
    let marker = format!("acquired index {schema}.");
    log.lines()
        .filter_map(|l| l.split(&marker).nth(1))
        .filter_map(|rest| rest.split_whitespace().next().map(str::to_string))
        .collect()
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_dry_run_leaves_saved_resume_state_untouched() -> Result<()> {
    let client = create_test_connection().await?;
    ensure_tool_tables(&client).await?;
    let schema = "dry_state";
    create_sized_indexes(&client, schema, &[100, 100, 100]).await?;

    for (label, rows, args) in [
        ("plain, pending rows", vec![("idx_0", "completed"), ("idx_1", "pending"), ("idx_2", "failed")], vec!["--dry-run"]),
        ("resume, pending rows", vec![("idx_0", "completed"), ("idx_1", "pending"), ("idx_2", "in_progress")], vec!["--dry-run", "--resume"]),
        ("resume, nothing pending", vec![("idx_0", "completed")], vec!["--dry-run", "--resume"]),
        ("plain, no rows", vec![], vec!["--dry-run"]),
        ("resume, no rows", vec![], vec!["--dry-run", "--resume"]),
    ] {
        seed_state(&client, schema, &rows).await?;
        let before = saved_state(&client, schema).await?;
        let run = run_reindexer(schema, &args).await?;
        let after = saved_state(&client, schema).await?;
        assert_eq!(run.code, Some(0), "{label}: {}", run.log);
        assert_eq!(before, after, "{label}: dry run must not change saved state");
    }

    seed_state(&client, schema, &[]).await?;
    drop_test_schema(&client, schema).await?;
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_dry_run_resume_previews_what_resume_processes() -> Result<()> {
    let client = create_test_connection().await?;
    ensure_tool_tables(&client).await?;
    let schema = "dry_resume";
    create_sized_indexes(&client, schema, &[100, 100, 100, 100]).await?;

    for rows in [
        // pending work: only the unfinished rows, in the order they were saved
        vec![("idx_2", "pending"), ("idx_0", "completed"), ("idx_3", "failed"), ("idx_1", "pending")],
        // nothing pending: a new session from discovery without the finished indexes
        vec![("idx_0", "completed"), ("idx_2", "skipped")],
    ] {
        // --resume looks for pending rows in every schema, so start from an empty table
        client.execute("DELETE FROM reindexer.reindex_state", &[]).await?;
        seed_state(&client, schema, &rows).await?;
        let preview = run_reindexer(schema, &["--dry-run", "--resume"]).await?;
        let real = run_reindexer(schema, &["--resume"]).await?;
        assert_eq!(real.code, Some(0), "{}", real.log);
        assert_eq!(previewed(&preview.log), processed(&real.log, schema), "state {rows:?}\n{}", preview.log);
        assert!(!processed(&real.log, schema).is_empty(), "{}", real.log);
    }

    // Pending work in another schema only: a real resume does nothing here, and the preview agrees
    client.execute("DELETE FROM reindexer.reindex_state", &[]).await?;
    seed_state(&client, schema, &[("idx_0", "completed")]).await?;
    seed_state(&client, "dry_resume_other", &[("idx_0", "pending")]).await?;
    let preview = run_reindexer(schema, &["--dry-run", "--resume"]).await?;
    let real = run_reindexer(schema, &["--resume"]).await?;
    assert_eq!(previewed(&preview.log), processed(&real.log, schema), "{}", preview.log);
    assert!(processed(&real.log, schema).is_empty(), "{}", real.log);
    client.execute("DELETE FROM reindexer.reindex_state", &[]).await?;

    // The saved order, not alphabetical order, is the resume order
    seed_state(&client, schema, &[("idx_2", "pending"), ("idx_3", "pending"), ("idx_1", "pending")]).await?;
    let real = run_reindexer(schema, &["--resume"]).await?;
    assert_eq!(processed(&real.log, schema), ["idx_2", "idx_3", "idx_1"], "{}", real.log);

    seed_state(&client, schema, &[]).await?;
    drop_test_schema(&client, schema).await?;
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_dry_run_applies_the_same_filters_as_a_real_run() -> Result<()> {
    let client = create_test_connection().await?;
    ensure_tool_tables(&client).await?;
    let schema = "dry_filters";
    create_sized_indexes(&client, schema, &[100, 100]).await?;
    client
        .batch_execute(&format!("CREATE INDEX idx_left_ccnew ON {schema}.t0 (id)"))
        .await?;
    let logbook_sql = "SELECT count(*) FROM reindexer.reindex_logbook WHERE schema_name = $1";
    let before: i64 = client.query_one(logbook_sql, &[&schema]).await?.get(0);

    let preview = run_reindexer(schema, &["--dry-run", "--exclude-indexes", "idx_1"]).await?;
    let after: i64 = client.query_one(logbook_sql, &[&schema]).await?.get(0);
    let real = run_reindexer(schema, &["--exclude-indexes", "idx_1"]).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(previewed(&preview.log), ["idx_0"], "{}", preview.log);
    assert_eq!(processed(&real.log, schema), ["idx_0"], "{}", real.log);
    assert_eq!(before, after, "a dry run must not write logbook rows");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_order_by_size_is_honoured_when_processing() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "order_size";
    // idx_0..idx_7: sizes deliberately shuffled relative to the names
    let rows = [90_000, 10_000, 130_000, 50_000, 150_000, 30_000, 110_000, 70_000];
    let ascending = ["idx_1", "idx_5", "idx_3", "idx_7", "idx_0", "idx_6", "idx_2", "idx_4"];
    let descending: Vec<&str> = ascending.iter().rev().copied().collect();

    for (args, expected) in [
        (vec!["--order-by-size", "asc"], ascending.to_vec()),
        (vec!["--order-by-size", "desc"], descending),
        (vec![], ascending.to_vec()), // documented default: smallest first
    ] {
        create_sized_indexes(&client, schema, &rows).await?;
        let run = run_reindexer(schema, &args).await?;
        assert_eq!(run.code, Some(0), "{}", run.log);
        assert_eq!(processed(&run.log, schema), expected, "args {args:?}\n{}", run.log);
    }
    drop_test_schema(&client, schema).await?;
    Ok(())
}

/// Index names a real run actually rebuilt, in order
fn rebuilt(log: &str, schema: &str) -> Vec<String> {
    let marker = format!("Reindexed {schema}.");
    log.lines()
        .filter_map(|l| l.split(&marker).nth(1))
        .filter_map(|rest| rest.split_whitespace().next().map(str::to_string))
        .collect()
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_dry_run_applies_the_bloat_filter_like_a_real_run() -> Result<()> {
    let client = create_test_connection().await?;
    ensure_tool_tables(&client).await?;
    let schema = "dry_bloat";
    drop_test_schema(&client, schema).await?;
    // idx_t: 90% deleted. idx_healthy: fresh. idx_tiny: one page, so bloat is unknown.
    create_index_for_bloat(&client, schema, "idx_t", 100_000, true).await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE {schema}.healthy AS SELECT g AS id FROM generate_series(1, 100000) g;
             CREATE INDEX idx_healthy ON {schema}.healthy (id);
             CREATE TABLE {schema}.tiny (id int);
             CREATE INDEX idx_tiny ON {schema}.tiny (id);
             ANALYZE {schema}.healthy;"
        ))
        .await?;
    let logbook_sql = "SELECT count(*) FROM reindexer.reindex_logbook WHERE schema_name = $1";
    let oid_before = index_oid(&client, schema, "t").await?;
    let logbook_before: i64 = client.query_one(logbook_sql, &[&schema]).await?.get(0);

    let preview = run_reindexer(schema, &["--dry-run", "--reindex-only-bloated", "30"]).await?;
    let oid_after_preview = index_oid(&client, schema, "t").await?;
    let logbook_after_preview: i64 = client.query_one(logbook_sql, &[&schema]).await?.get(0);
    let unfiltered = run_reindexer(schema, &["--dry-run"]).await?;
    let nothing = run_reindexer(schema, &["--dry-run", "--reindex-only-bloated", "100"]).await?;
    let real = run_reindexer(schema, &["--reindex-only-bloated", "30"]).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(preview.code, Some(0), "{}", preview.log);
    assert_eq!(previewed(&preview.log), ["idx_t"], "{}", preview.log);
    assert_eq!(rebuilt(&real.log, schema), previewed(&preview.log), "{}", real.log);
    assert!(preview.log.contains(&format!("a real run would skip {schema}.idx_healthy")), "{}", preview.log);
    assert!(preview.log.contains(&format!("Cannot estimate bloat, a real run would skip {schema}.idx_tiny")), "{}", preview.log);
    assert!(preview.log.contains("1 of 3 indexes qualify, 1 below the threshold, 1 cannot be estimated"), "{}", preview.log);
    assert_eq!(previewed(&unfiltered.log).len(), 3, "without the filter all are listed: {}", unfiltered.log);
    assert!(previewed(&nothing.log).is_empty() && nothing.code == Some(0), "{}", nothing.log);
    assert!(nothing.log.contains("Total indexes to reindex: 0"), "{}", nothing.log);
    assert_eq!(oid_before, oid_after_preview, "a dry run must not rebuild");
    assert_eq!(logbook_before, logbook_after_preview, "a dry run must not write logbook rows");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_run_longer_than_the_shutdown_timeout_finishes() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "long_run";
    create_sized_indexes(&client, schema, &[100, 100, 100, 100]).await?;

    // Four acquisitions paced 9s apart keep the run going well past the 30s shutdown timeout
    let run = run_reindexer(schema, &["--pacing-ms", "9000"]).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(run.code, Some(0), "{}", run.log);
    assert_eq!(rebuilt(&run.log, schema).len(), 4, "{}", run.log);
    assert!(!run.log.contains("Cancellation detected"), "{}", run.log);
    Ok(())
}

// ---------------------------------------------------------------------------
// plan --format plan  ->  apply, end to end through the binary
// ---------------------------------------------------------------------------

/// Runs the binary with `subcommand`, the test server's connection options and `extra`
async fn run_subcommand(subcommand: &str, dbname: &str, user: &str, password: &str, extra: &[&str]) -> Result<(Option<i32>, String)> {
    let (host, port, ..) = get_db_config();
    let mut args: Vec<String> = [subcommand, "--host", &host, "--port", &port.to_string(), "--database", dbname, "--username", user]
        .iter()
        .map(|s| s.to_string())
        .collect();
    args.extend(extra.iter().map(|s| s.to_string()));
    let password = password.to_string();
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_pg-reindexer"))
            .args(&args)
            .env("PG_PASSWORD", &password)
            .output()
    })
    .await??;
    Ok((
        output.status.code(),
        format!("{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr)),
    ))
}

/// A directory holding one plan file and the log of the runs that use it
struct PlanDir {
    dir: tempfile::TempDir,
}

impl PlanDir {
    fn new() -> Result<Self> {
        Ok(Self { dir: tempfile::TempDir::new()? })
    }

    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).to_str().unwrap().to_string()
    }

    async fn plan(&self, schema: &str, extra: &[&str]) -> Result<pg_reindexer::plan_file::PlanFile> {
        let (_, _, database, user, password) = get_db_config();
        let path = self.path("plan.json");
        let mut args = vec!["--schema", schema, "--format", "plan", "--output", &path, "--force"];
        args.extend_from_slice(extra);
        let (code, output) = run_subcommand("plan", &database, &user, &password, &args).await?;
        assert_eq!(code, Some(0), "{output}");
        pg_reindexer::plan_file::PlanFile::read(&path)
    }

    /// Writes `plan` over the plan file without updating its checksum, like a hand edit
    fn overwrite(&self, plan: &pg_reindexer::plan_file::PlanFile) -> Result<()> {
        std::fs::write(self.path("plan.json"), serde_json::to_string_pretty(plan)?)?;
        Ok(())
    }

    fn apply_args(&self, extra: &[&str]) -> Vec<String> {
        let mut args: Vec<String> = vec!["--plan".into(), self.path("plan.json"), "--log-file".into(), self.path("apply.log")];
        if !extra.contains(&"--threads") {
            args.extend(["--threads".into(), "1".into()]);
        }
        args.extend(extra.iter().map(|s| s.to_string()));
        args
    }

    async fn apply(&self, extra: &[&str]) -> Result<(Option<i32>, String)> {
        let (_, _, database, user, password) = get_db_config();
        let args = self.apply_args(extra);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        run_subcommand("apply", &database, &user, &password, &args).await
    }

    /// Starts apply and returns the child process
    fn spawn_apply(&self, extra: &[&str]) -> Result<std::process::Child> {
        let (host, port, database, user, password) = get_db_config();
        Ok(std::process::Command::new(env!("CARGO_BIN_EXE_pg-reindexer"))
            .args(["apply", "--host", &host, "--port", &port.to_string(), "--database", &database, "--username", &user])
            .args(self.apply_args(extra))
            .env("PG_PASSWORD", &password)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()?)
    }
}

fn plan_names(plan: &pg_reindexer::plan_file::PlanFile) -> Vec<String> {
    plan.items.iter().map(|i| i.index.clone()).collect()
}

/// `(index, status)` of a plan's logbook rows, in the order they were written
async fn plan_logbook(client: &Client, plan_id: &str) -> Result<Vec<(String, String)>> {
    Ok(client
        .query(
            "SELECT index_name::text, reindex_status::text FROM reindexer.reindex_logbook
             WHERE plan_id = $1 ORDER BY reindex_time, ctid",
            &[&plan_id],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect())
}

async fn plan_state(client: &Client, plan_id: &str) -> Result<std::collections::BTreeMap<String, String>> {
    Ok(client
        .query("SELECT index_name::text, state::text FROM reindexer.reindex_state WHERE plan_id = $1", &[&plan_id])
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect())
}

/// OIDs of every index of `schema`, by name; a rebuild with CONCURRENTLY changes the OID
async fn index_oids(client: &Client, schema: &str) -> Result<std::collections::BTreeMap<String, u32>> {
    Ok(client
        .query(
            "SELECT c.relname::text, c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relkind = 'i'",
            &[&schema],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect())
}

fn changed_oids(before: &std::collections::BTreeMap<String, u32>, after: &std::collections::BTreeMap<String, u32>) -> Vec<String> {
    before.iter().filter(|(name, oid)| after.get(*name).is_some_and(|new| new != *oid)).map(|(n, _)| n.clone()).collect()
}

/// One schema with every kind of index; only `plain_*` may ever be planned
async fn create_index_kinds(client: &Client, schema: &str) -> Result<()> {
    drop_test_schema(client, schema).await?;
    create_test_schema(client, schema).await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE {schema}.t (id int PRIMARY KEY, u int, a int, b text, tags int[], r int4range, p point);
             INSERT INTO {schema}.t SELECT g, g, g % 100, 'x' || g, ARRAY[g], int4range(g * 10, g * 10 + 1), point(g, g)
               FROM generate_series(1, 2000) g;
             CREATE UNIQUE INDEX uniq_idx ON {schema}.t (u);
             ALTER TABLE {schema}.t ADD CONSTRAINT uniq_con UNIQUE (a, id);
             ALTER TABLE {schema}.t ADD CONSTRAINT excl_con EXCLUDE USING gist (r WITH &&);
             CREATE INDEX gin_idx ON {schema}.t USING gin (tags);
             CREATE INDEX gist_idx ON {schema}.t USING gist (p);
             CREATE INDEX brin_idx ON {schema}.t USING brin (a);
             CREATE INDEX hash_idx ON {schema}.t USING hash (b);
             CREATE INDEX excl_btree ON {schema}.t (b, a);
             ALTER TABLE {schema}.t ADD CONSTRAINT excl_btree_con EXCLUDE USING btree (id WITH =);
             CREATE INDEX plain_simple ON {schema}.t (a);
             CREATE INDEX plain_expression ON {schema}.t (lower(b));
             CREATE INDEX plain_partial ON {schema}.t (b) WHERE a > 5;
             CREATE TABLE {schema}.parts (id int, v int) PARTITION BY RANGE (id);
             CREATE TABLE {schema}.parts_1 PARTITION OF {schema}.parts FOR VALUES FROM (0) TO (1000);
             CREATE INDEX plain_partitioned ON {schema}.parts (v);
             CREATE TABLE {schema}.small (id int);
             CREATE INDEX plain_invalid ON {schema}.small (id);
             CREATE INDEX plain_left_ccnew ON {schema}.small (id);
             UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{schema}.plain_invalid'::regclass;
             ANALYZE {schema}.t;"
        ))
        .await?;
    client
        .batch_execute(&format!("ALTER INDEX {schema}.plain_left_ccnew RENAME TO plain_simple_ccnew"))
        .await?;
    Ok(())
}

const ELIGIBLE_KINDS: [&str; 5] =
    ["excl_btree", "parts_1_v_idx", "plain_expression", "plain_partial", "plain_simple"];

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_round_trip_over_every_index_kind() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_kinds";
    create_index_kinds(&client, schema).await?;
    let dir = PlanDir::new()?;
    let plan = dir.plan(schema, &["--sort-by", "size"]).await?;

    let mut planned = plan_names(&plan);
    planned.sort();
    assert_eq!(planned, ELIGIBLE_KINDS, "only plain, non-unique B-tree indexes");
    let file = std::fs::read_to_string(dir.path("plan.json"))?;
    assert!(!file.contains("REINDEX") && !file.contains("CREATE"), "no SQL in the plan file");

    let before = index_oids(&client, schema).await?;
    let (code, output) = dir.apply(&[]).await?;
    let after = index_oids(&client, schema).await?;
    let logbook = plan_logbook(&client, &plan.plan_id).await?;
    let saved = plan_state(&client, &plan.plan_id).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(code, Some(0), "{output}");
    assert_eq!(processed(&output, schema), plan_names(&plan), "workers follow the plan order\n{output}");
    let expected: Vec<(String, String)> = plan_names(&plan).into_iter().map(|n| (n, "success".into())).collect();
    assert_eq!(logbook, expected, "every logbook row carries the plan id, in plan order");
    assert_eq!(changed_oids(&before, &after), ELIGIBLE_KINDS, "nothing else was rebuilt");
    assert!(saved.values().all(|s| s == "completed") && saved.len() == 5, "{saved:?}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_with_several_threads_keeps_per_table_order() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_threads";
    drop_test_schema(&client, schema).await?;
    create_test_schema(&client, schema).await?;
    for t in 0..4 {
        client
            .batch_execute(&format!(
                "CREATE TABLE {schema}.t{t} AS SELECT g AS a, g AS b, g AS c FROM generate_series(1, {}) g;
                 CREATE INDEX i{t}_a ON {schema}.t{t} (a); CREATE INDEX i{t}_b ON {schema}.t{t} (b);
                 CREATE INDEX i{t}_c ON {schema}.t{t} (c);",
                1000 * (t + 1)
            ))
            .await?;
    }
    let dir = PlanDir::new()?;
    let plan = dir.plan(schema, &["--sort-by", "size"]).await?;
    let (code, output) = dir.apply(&["--threads", "4"]).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(code, Some(0), "{output}");
    let order = processed(&output, schema);
    let mut unique = order.clone();
    unique.sort();
    unique.dedup();
    assert_eq!((order.len(), unique.len()), (12, 12), "each index exactly once\n{output}");
    for table in 0..4 {
        let of_table = |names: &[String]| -> Vec<String> {
            names.iter().filter(|n| n.starts_with(&format!("i{table}_"))).cloned().collect()
        };
        assert_eq!(of_table(&order), of_table(&plan_names(&plan)), "table t{table}\n{output}");
    }
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_drift_is_skipped_or_aborts() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_drift";
    ensure_tool_tables(&client).await?;
    create_sized_indexes(&client, schema, &[100, 200, 300, 400, 500, 600]).await?;
    let dir = PlanDir::new()?;
    let plan = dir.plan(schema, &["--sort-by", "size"]).await?;
    client
        .batch_execute(&format!(
            "DROP INDEX {schema}.idx_0;
             DROP INDEX {schema}.idx_1; CREATE INDEX idx_1 ON {schema}.t1 (id DESC);
             UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{schema}.idx_2'::regclass;
             DROP INDEX {schema}.idx_3; CREATE UNIQUE INDEX idx_3 ON {schema}.t3 (id);"
        ))
        .await?;

    let before = index_oids(&client, schema).await?;
    let (abort_code, abort_output) = dir.apply(&["--on-drift", "abort"]).await?;
    let after_abort = index_oids(&client, schema).await?;
    let logbook_after_abort = plan_logbook(&client, &plan.plan_id).await?;
    let state_after_abort = plan_state(&client, &plan.plan_id).await?;

    let (dry_code, dry_output) = dir.apply(&["--dry-run"]).await?;
    let logbook_after_dry = plan_logbook(&client, &plan.plan_id).await?;
    let state_after_dry = plan_state(&client, &plan.plan_id).await?;
    let after_dry = index_oids(&client, schema).await?;

    let (code, output) = dir.apply(&[]).await?;
    let after = index_oids(&client, schema).await?;
    let mut logbook = plan_logbook(&client, &plan.plan_id).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(abort_code, Some(1), "{abort_output}");
    assert!(abort_output.contains("4 plan item(s) would be skipped"), "{abort_output}");
    assert_eq!(after_abort, before, "abort rebuilds nothing");
    assert!(logbook_after_abort.is_empty() && state_after_abort.is_empty(), "abort writes nothing");

    assert_eq!(dry_code, Some(0), "{dry_output}");
    assert!(logbook_after_dry.is_empty() && state_after_dry.is_empty(), "a dry run writes nothing");
    assert_eq!(after_dry, before);

    assert_eq!(code, Some(0), "{output}");
    assert_eq!(changed_oids(&before, &after), ["idx_4", "idx_5"], "{output}");
    assert_eq!(previewed(&dry_output), rebuilt(&output, schema), "the preview lists what apply runs");
    logbook.sort();
    let expected: Vec<(String, String)> = [
        ("idx_0", "skipped_plan_drift"),
        ("idx_1", "skipped_plan_drift"),
        ("idx_2", "invalid_index"),
        ("idx_3", "skipped_plan_drift"),
        ("idx_4", "success"),
        ("idx_5", "success"),
    ]
    .map(|(a, b)| (a.to_string(), b.to_string()))
    .into();
    assert_eq!(logbook, expected, "{output}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_never_rebuilds_ineligible_indexes_added_by_hand() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_handedit";
    create_index_kinds(&client, schema).await?;
    let dir = PlanDir::new()?;
    let mut plan = dir.plan(schema, &["--exclude-indexes", "excl_btree,parts_1_v_idx,plain_expression,plain_partial"]).await?;
    assert_eq!(plan_names(&plan), ["plain_simple"]);
    let approved = plan.sha256.clone();

    // Add every ineligible index, each with its real current definition hash
    let forbidden = ["t_pkey", "uniq_idx", "uniq_con", "excl_con", "gin_idx", "gist_idx", "brin_idx", "hash_idx", "excl_btree_con"];
    let wanted: Vec<(&str, &str)> = forbidden.iter().map(|name| (schema, *name)).collect();
    let catalog = pg_reindexer::drift::fetch_catalog_indexes(&client, &wanted).await?;
    for (offset, name) in forbidden.iter().enumerate() {
        let current = &catalog[&(schema.to_string(), name.to_string())];
        let mut item = plan.items[0].clone();
        item.seq = 10 + offset as u64;
        item.index = name.to_string();
        item.table = current.table.clone();
        item.indexdef_md5 = current.indexdef_md5.clone();
        plan.items.push(item);
    }
    dir.overwrite(&plan)?;

    let before = index_oids(&client, schema).await?;
    let (refused_code, refused) = dir.apply(&[]).await?;
    let (approved_code, with_approved_hash) = dir.apply(&["--allow-modified-plan", "--expect-sha256", &approved]).await?;
    let unchanged = index_oids(&client, schema).await?;
    let (code, output) = dir.apply(&["--allow-modified-plan"]).await?;
    let after = index_oids(&client, schema).await?;
    let logbook = plan_logbook(&client, &plan.plan_id).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(refused_code, Some(1), "{refused}");
    assert!(refused.contains("Checksum mismatch"), "{refused}");
    assert_eq!(approved_code, Some(1), "{with_approved_hash}");
    assert!(with_approved_hash.contains("--expect-sha256 mismatch"), "{with_approved_hash}");
    assert_eq!(unchanged, before);

    assert_eq!(code, Some(0), "{output}");
    assert!(output.contains("MODIFIED plan"), "{output}");
    assert_eq!(changed_oids(&before, &after), ["plain_simple"], "{output}");
    assert!(logbook.contains(&("*".to_string(), "plan_override".to_string())), "{logbook:?}");
    for name in forbidden {
        assert!(logbook.contains(&(name.to_string(), "skipped_plan_drift".to_string())), "{name}: {logbook:?}");
    }
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_refuses_another_cluster_version_or_database() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_target";
    create_sized_indexes(&client, schema, &[100]).await?;
    let dir = PlanDir::new()?;
    let original = dir.plan(schema, &[]).await?;
    let before = index_oids(&client, schema).await?;

    let mut results = Vec::new();
    for (expected, edit) in [
        ("Wrong cluster", (|p| p.source.system_identifier = "1".into()) as fn(&mut pg_reindexer::plan_file::PlanFile)),
        ("major version mismatch", |p| p.source.server_version_num -= 10_000),
        ("Wrong database", |p| p.source.database = "elsewhere".into()),
    ] {
        let mut plan = original.clone();
        edit(&mut plan);
        plan.seal()?;
        dir.overwrite(&plan)?;
        results.push((expected, dir.apply(&[]).await?));
    }
    let after = index_oids(&client, schema).await?;
    drop_test_schema(&client, schema).await?;

    for (expected, (code, output)) in results {
        assert_eq!(code, Some(1), "{output}");
        assert!(output.contains(expected), "{expected}: {output}");
    }
    assert_eq!(before, after);
    Ok(())
}

/// Waits until `check` returns true, for at most 30 seconds
async fn wait_for_rows(client: &Client, sql: &str, parameter: &str, at_least: i64) -> Result<()> {
    for _ in 0..300 {
        let count: i64 = client.query_one(sql, &[&parameter]).await?.get(0);
        if count >= at_least {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    anyhow::bail!("timed out waiting for: {sql}")
}

const COMPLETED_ROWS: &str = "SELECT count(*) FROM reindexer.reindex_state WHERE plan_id = $1 AND state = 'completed'";

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_resumes_after_sigint_and_rejects_other_plans() -> Result<()> {
    let client = create_test_connection().await?;
    ensure_tool_tables(&client).await?;
    client.execute("DELETE FROM reindexer.reindex_state", &[]).await?;
    let schema = "pa_resume";
    create_sized_indexes(&client, schema, &[100, 200, 300, 400]).await?;
    let dir = PlanDir::new()?;
    let plan = dir.plan(schema, &["--sort-by", "size"]).await?;

    let (no_progress_code, no_progress) = dir.apply(&["--resume"]).await?;

    let mut child = dir.spawn_apply(&["--pacing-ms", "1500"])?;
    wait_for_rows(&client, COMPLETED_ROWS, &plan.plan_id, 1).await?;
    std::process::Command::new("kill").args(["-INT", &child.id().to_string()]).status()?;
    let status = tokio::task::spawn_blocking(move || child.wait()).await??;
    let interrupted = plan_state(&client, &plan.plan_id).await?;

    // A different plan must not continue this one
    let other_dir = PlanDir::new()?;
    other_dir.plan(schema, &[]).await?;
    let (other_code, other_output) = other_dir.apply(&["--resume"]).await?;

    // Neither must a reindex run: for it, the plan's unfinished rows are not saved progress
    let legacy_has_pending = pg_reindexer::state::has_pending_indexes(&client, None).await?;
    let legacy_loads =
        pg_reindexer::state::load_pending_indexes_for_schemas(&client, &[schema.to_string()], None).await?;
    let legacy_preview = run_reindexer(schema, &["--dry-run", "--resume"]).await?;
    let before_dry = plan_state(&client, &plan.plan_id).await?;
    let (dry_code, dry_output) = dir.apply(&["--resume", "--dry-run"]).await?;
    let after_dry = plan_state(&client, &plan.plan_id).await?;

    let (code, output) = dir.apply(&["--resume"]).await?;
    let finished = plan_state(&client, &plan.plan_id).await?;
    let logbook = plan_logbook(&client, &plan.plan_id).await?;
    let (again_code, again) = dir.apply(&["--resume"]).await?;
    drop_test_schema(&client, schema).await?;
    client.execute("DELETE FROM reindexer.reindex_state", &[]).await?;

    assert_eq!(no_progress_code, Some(1), "{no_progress}");
    assert!(no_progress.contains("No saved progress"), "{no_progress}");
    assert!(status.code().is_some());
    let done_before = interrupted.values().filter(|s| *s == "completed").count();
    assert!(done_before >= 1 && done_before < 4, "interrupted mid-run: {interrupted:?}");

    assert_eq!(other_code, Some(1), "{other_output}");
    assert!(other_output.contains("belongs to a different plan") && other_output.contains(&plan.plan_id), "{other_output}");
    assert!(!legacy_has_pending && legacy_loads.is_empty(), "a reindex run does not resume plan rows");
    // With nothing of its own to resume it starts a new session, which as before leaves out
    // what is already marked completed
    assert_eq!(previewed(&legacy_preview.log).len(), 4 - done_before, "{}", legacy_preview.log);

    assert_eq!(dry_code, Some(0), "{dry_output}");
    assert_eq!(before_dry, after_dry, "apply --resume --dry-run writes nothing");
    assert_eq!(code, Some(0), "{output}");
    assert_eq!(previewed(&dry_output), rebuilt(&output, schema), "{output}");
    assert_eq!(rebuilt(&output, schema).len(), 4 - done_before, "only unfinished items run\n{output}");
    assert!(finished.values().all(|s| s == "completed"), "{finished:?}");
    let order: Vec<String> = logbook.iter().filter(|(_, s)| s == "success").map(|(n, _)| n.clone()).collect();
    assert_eq!(order, plan_names(&plan), "each item rebuilt once, in plan order");
    assert_eq!(again_code, Some(0), "{again}");
    assert!(again.contains("Nothing left to do"), "{again}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_recovers_after_being_killed_mid_rebuild() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_killed";
    create_sized_indexes(&client, schema, &[100, 200, 300]).await?;
    let dir = PlanDir::new()?;
    let plan = dir.plan(schema, &["--sort-by", "size"]).await?;
    // Smallest last in size ranking: hold a lock that stalls the second rebuild
    let blocked_table = plan.items[1].table.clone();
    let holder = connect_to(&get_db_config().2).await?;
    holder
        .batch_execute(&format!("BEGIN; LOCK TABLE {schema}.{blocked_table} IN SHARE UPDATE EXCLUSIVE MODE"))
        .await?;

    let mut child = dir.spawn_apply(&["--max-transaction-age-seconds", "0"])?;
    let waiting = "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'reindexer'
                   AND wait_event_type = 'Lock' AND query LIKE '%' || $1::text || '%'";
    wait_for_rows(&client, waiting, schema, 1).await?;
    child.kill()?;
    tokio::task::spawn_blocking(move || child.wait()).await??;
    // The server notices a dead client only later, so end its backends
    client
        .execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'reindexer'", &[])
        .await?;
    holder.batch_execute("COMMIT").await?;
    let killed = plan_state(&client, &plan.plan_id).await?;

    let (code, output) = dir.apply(&["--resume", "--clean-orphaned-indexes"]).await?;
    let finished = plan_state(&client, &plan.plan_id).await?;
    let leftovers: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid
             JOIN pg_namespace n ON n.oid = i.relnamespace
             WHERE n.nspname = $1 AND (NOT x.indisvalid OR i.relname LIKE '%ccnew%')",
            &[&schema],
        )
        .await?
        .get(0);
    drop_test_schema(&client, schema).await?;

    assert_eq!(killed.values().filter(|s| *s == "in_progress").count(), 1, "{killed:?}");
    assert_eq!(code, Some(0), "{output}");
    assert!(finished.values().all(|s| s == "completed") && finished.len() == 3, "{finished:?}\n{output}");
    assert_eq!(leftovers, 0, "--clean-orphaned-indexes removes what the killed rebuild left\n{output}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_long_transaction_exits_3_and_can_be_turned_off() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_longtxn";
    create_sized_indexes(&client, schema, &[100, 100]).await?;
    let dir = PlanDir::new()?;
    dir.plan(schema, &[]).await?;
    let database: &'static str = Box::leak(get_db_config().2.into_boxed_str());
    let holder = hold_open_aged(
        database,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM pg_class",
        12,
        "COMMIT",
    )
    .await?;

    let before = index_oids(&client, schema).await?;
    let (code, output) = dir
        .apply(&["--max-transaction-age-seconds", "1", "--long-transaction-wait-secs", "2"])
        .await?;
    let after = index_oids(&client, schema).await?;
    let (off_code, off_output) = dir
        .apply(&["--max-transaction-age-seconds", "0", "--concurrently", "false"])
        .await?;
    holder.await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(code, Some(3), "{output}");
    assert_eq!(before, after, "nothing was rebuilt");
    assert_eq!(off_code, Some(0), "{off_output}");
    assert_eq!(rebuilt(&off_output, schema).len(), 2, "{off_output}");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_with_tablespace_comment_analyze_and_throttle() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_options";
    let tablespace = "reindexer_test_space";
    let has_tablespace: bool = client
        .query_one("SELECT EXISTS (SELECT 1 FROM pg_tablespace WHERE spcname = $1)", &[&tablespace])
        .await?
        .get(0);
    create_sized_indexes(&client, schema, &[100, 200]).await?;
    let dir = PlanDir::new()?;
    let plan = dir.plan(schema, &[]).await?;

    let mut args = vec!["--comment", "--analyze-tables", "t0", "--max-replica-lag-bytes", "1000000", "--pacing-ms", "1"];
    if has_tablespace {
        args.extend(["--tablespace", tablespace]);
    }
    let (code, output) = dir.apply(&args).await?;
    let commented: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND obj_description(c.oid, 'pg_class') LIKE 'Reindexed by pg-reindexer%'",
            &[&schema],
        )
        .await?
        .get(0);
    // A rebuild, even onto another tablespace, keeps the definition hash: the same plan
    // still matches
    let (second_code, second) = dir.apply(&["--on-drift", "abort"]).await?;
    let moved: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_indexes WHERE schemaname = $1 AND tablespace = $2",
            &[&schema, &tablespace],
        )
        .await?
        .get(0);
    let wanted: Vec<(&str, &str)> = plan.items.iter().map(|i| (schema, i.index.as_str())).collect();
    client.batch_execute(&format!("SET search_path = {schema}")).await?;
    let current = pg_reindexer::drift::fetch_catalog_indexes(&client, &wanted).await?;
    let search_path: String = client.query_one("SHOW search_path", &[]).await?.get(0);
    drop_test_schema(&client, schema).await?;

    assert_eq!(code, Some(0), "{output}");
    assert_eq!(commented, 2, "{output}");
    assert!(output.contains(&format!("ANALYZE completed for {schema}.t0")), "{output}");
    assert_eq!(second_code, Some(0), "{second}");
    if has_tablespace {
        assert_eq!(moved, 2, "{output}");
    } else {
        eprintln!("tablespace {tablespace} not present: that part was not exercised");
    }
    for item in &plan.items {
        assert_eq!(current[&(schema.to_string(), item.index.clone())].indexdef_md5, item.indexdef_md5,
            "the hash is the same whatever search_path the session has");
    }
    assert_eq!(search_path, schema, "the caller's search_path is left alone");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_bloat_filter_leaves_unknown_bloat_out_and_counts_it() -> Result<()> {
    let client = create_test_connection().await?;
    let schema = "pa_bloat";
    drop_test_schema(&client, schema).await?;
    create_index_for_bloat(&client, schema, "idx_t", 100_000, true).await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE {schema}.tiny (id int); CREATE INDEX idx_tiny ON {schema}.tiny (id);"
        ))
        .await?;
    let (_, _, database, user, password) = get_db_config();
    let dir = PlanDir::new()?;
    let path = dir.path("plan.json");
    let (code, output) = run_subcommand(
        "plan", &database, &user, &password,
        &["--schema", schema, "--format", "plan", "-o", &path, "--reindex-only-bloated", "30"],
    )
    .await?;
    let filtered = pg_reindexer::plan_file::PlanFile::read(&path)?;
    let unfiltered = dir.plan(schema, &[]).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(code, Some(0), "{output}");
    assert_eq!(plan_names(&filtered), ["idx_t"]);
    assert!(output.contains("1 whose bloat cannot be estimated"), "{output}");
    assert_eq!(unfiltered.items.len(), 2);
    let tiny = unfiltered.items.iter().find(|i| i.index == "idx_tiny").unwrap();
    assert_eq!(tiny.estimated_bloat_percent, None, "unknown is null, not 0");
    Ok(())
}

/// A fresh database and a role that may only read: planning must work and write nothing,
/// a dry run must not create the tool's schema, and a run must upgrade tables made by an
/// earlier release.
#[tokio::test]
#[ignore] // Requires database connection and a superuser
async fn test_plan_apply_permissions_dry_run_and_table_upgrade() -> Result<()> {
    let admin = create_test_connection().await?;
    let (_, _, _, user, password) = get_db_config();
    let database = "pa_fresh_db";
    let role = "pa_reader";
    admin.batch_execute(&format!("DROP DATABASE IF EXISTS {database} WITH (FORCE)")).await?;
    admin.batch_execute(&format!("CREATE DATABASE {database}")).await?;
    admin.batch_execute(&format!("DROP ROLE IF EXISTS {role}")).await?;
    admin.batch_execute(&format!("CREATE ROLE {role} LOGIN PASSWORD 'pa-reader-secret'")).await?;
    let client = connect_to(database).await?;
    client
        .batch_execute(&format!(
            "CREATE SCHEMA app; CREATE TABLE app.t (id int); CREATE INDEX app_idx ON app.t (id);
             GRANT USAGE ON SCHEMA app TO {role}; GRANT SELECT ON app.t TO {role}"
        ))
        .await?;
    let dir = PlanDir::new()?;
    let path = dir.path("plan.json");
    let (plan_code, plan_output) = run_subcommand(
        "plan", database, role, "pa-reader-secret",
        &["--schema", "app", "--format", "plan", "-o", &path],
    )
    .await?;
    let tool_schema = "SELECT to_regnamespace('reindexer') IS NOT NULL";
    let after_plan: bool = client.query_one(tool_schema, &[]).await?.get(0);
    let written = std::fs::read_to_string(&path)?;
    assert!(!written.contains("pa-reader-secret") && !written.contains("password"), "{written}");

    let apply_args = dir.apply_args(&["--dry-run"]);
    let apply_args: Vec<&str> = apply_args.iter().map(String::as_str).collect();
    let (dry_code, dry_output) = run_subcommand("apply", database, &user, &password, &apply_args).await?;
    let after_dry: bool = client.query_one(tool_schema, &[]).await?.get(0);

    // Tables as an earlier release made them: no plan_id, and a row of an unfinished run
    client
        .batch_execute(
            "CREATE SCHEMA reindexer;
             CREATE TABLE reindexer.reindex_logbook (schema_name VARCHAR(255) NOT NULL, index_name VARCHAR(255) NOT NULL,
               index_type VARCHAR(255) NOT NULL, reindex_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
               reindex_status VARCHAR(255) NOT NULL, before_size BIGINT, after_size BIGINT, size_change REAL, reindex_duration REAL);
             INSERT INTO reindexer.reindex_logbook VALUES ('old', 'old_idx', 'btree', now(), 'success', 1, 1, 0, 0);
             CREATE TABLE reindexer.reindex_state (id SERIAL PRIMARY KEY, schema_name VARCHAR(255) NOT NULL,
               table_name VARCHAR(255) NOT NULL, index_name VARCHAR(255) NOT NULL, index_type VARCHAR(255) NOT NULL,
               state VARCHAR(50) NOT NULL DEFAULT 'pending', session_id VARCHAR(255),
               created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
               UNIQUE(schema_name, index_name));
             INSERT INTO reindexer.reindex_state (schema_name, table_name, index_name, index_type) VALUES ('old', 't', 'old_idx', 'btree')",
        )
        .await?;
    // On the old tables a resume preview still reads them, and apply finds nothing to resume
    let resume_args = dir.apply_args(&["--resume", "--dry-run"]);
    let resume_args: Vec<&str> = resume_args.iter().map(String::as_str).collect();
    let (old_resume_code, old_resume) = run_subcommand("apply", database, &user, &password, &resume_args).await?;

    let apply_args = dir.apply_args(&[]);
    let apply_args: Vec<&str> = apply_args.iter().map(String::as_str).collect();
    let (code, output) = run_subcommand("apply", database, &user, &password, &apply_args).await?;
    let old_rows: i64 = client
        .query_one("SELECT count(*) FROM reindexer.reindex_logbook WHERE schema_name = 'old' AND plan_id IS NULL", &[])
        .await?
        .get(0);
    let kept_state: i64 = client
        .query_one("SELECT count(*) FROM reindexer.reindex_state WHERE schema_name = 'old' AND state = 'pending'", &[])
        .await?
        .get(0);
    let new_rows: i64 = client
        .query_one("SELECT count(*) FROM reindexer.reindex_logbook WHERE schema_name = 'app' AND plan_id IS NOT NULL", &[])
        .await?
        .get(0);
    drop(client);
    admin.batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)")).await?;
    admin.batch_execute(&format!("DROP ROLE {role}")).await?;

    assert_eq!(plan_code, Some(0), "{plan_output}");
    assert!(!after_plan, "plan creates nothing");
    assert_eq!(dry_code, Some(0), "{dry_output}");
    assert!(!after_dry, "apply --dry-run creates nothing");
    assert_eq!(previewed(&dry_output), ["app_idx"], "{dry_output}");
    assert_eq!(old_resume_code, Some(1), "{old_resume}");
    assert!(old_resume.contains("No saved progress"), "{old_resume}");
    assert_eq!(code, Some(0), "{output}");
    assert_eq!((old_rows, new_rows, kept_state), (1, 1, 1), "old rows are kept, other schemas' state too");
    Ok(())
}

#[tokio::test]
#[ignore] // Requires database connection (see docs/TEST_DATABASE.md)
async fn test_plan_apply_skips_indexes_that_dropped_below_the_bloat_threshold() -> Result<()> {
    let client = create_test_connection().await?;
    ensure_tool_tables(&client).await?;
    let schema = "pa_rebloat";
    drop_test_schema(&client, schema).await?;
    create_test_schema(&client, schema).await?;
    for table in ["still", "rebuilt", "emptied"] {
        client
            .batch_execute(&format!(
                "CREATE TABLE {schema}.{table} AS SELECT g AS id FROM generate_series(1, 100000) g;
                 CREATE INDEX idx_{table} ON {schema}.{table} (id);
                 DELETE FROM {schema}.{table} WHERE id % 10 <> 0"
            ))
            .await?;
        // VACUUM cannot share a multi-statement batch
        client.batch_execute(&format!("VACUUM ANALYZE {schema}.{table}")).await?;
    }
    let dir = PlanDir::new()?;
    let plan = dir.plan(schema, &["--reindex-only-bloated", "30"]).await?;
    let mut planned = plan_names(&plan);
    planned.sort();
    assert_eq!(planned, ["idx_emptied", "idx_rebuilt", "idx_still"]);

    // After the plan: one is rebuilt by someone else, one shrinks to a page (bloat unknown)
    client.batch_execute(&format!("REINDEX INDEX {schema}.idx_rebuilt")).await?;
    client.batch_execute(&format!("TRUNCATE {schema}.emptied")).await?;

    let before = index_oids(&client, schema).await?;
    let (dry_code, dry_output) = dir.apply(&["--dry-run", "--on-drift", "abort"]).await?;
    let after_dry = (index_oids(&client, schema).await?, plan_logbook(&client, &plan.plan_id).await?);
    // Skips for bloat are not drift, so abort lets the run go ahead
    let (code, output) = dir.apply(&["--on-drift", "abort"]).await?;
    let after = index_oids(&client, schema).await?;
    let mut logbook = plan_logbook(&client, &plan.plan_id).await?;
    let saved = plan_state(&client, &plan.plan_id).await?;
    drop_test_schema(&client, schema).await?;

    assert_eq!(dry_code, Some(0), "{dry_output}");
    assert_eq!(previewed(&dry_output), ["idx_still"], "{dry_output}");
    assert_eq!(after_dry, (before.clone(), Vec::new()), "a dry run writes nothing");
    assert_eq!(code, Some(0), "{output}");
    assert_eq!(rebuilt(&output, schema), previewed(&dry_output), "{output}");
    assert_eq!(changed_oids(&before, &after), ["idx_still"], "{output}");
    logbook.sort();
    let expected: Vec<(String, String)> = [
        ("idx_emptied", "below_bloat_threshold"),
        ("idx_rebuilt", "below_bloat_threshold"),
        ("idx_still", "success"),
    ]
    .map(|(a, b)| (a.to_string(), b.to_string()))
    .into();
    assert_eq!(logbook, expected, "{output}");
    assert_eq!(
        saved.values().map(String::as_str).collect::<Vec<_>>(),
        ["skipped", "skipped", "completed"],
        "by name: emptied, rebuilt, still"
    );
    Ok(())
}
