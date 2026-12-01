//! What a plan may contain, and whether the database still matches a plan.
//!
//! `plan --format plan` and `apply` read the same catalog data through this module and apply
//! the same eligibility rule. `apply` never relies on what the file says an index is.

use crate::index_operations::is_temporary_concurrent_reindex_index;
use crate::plan_file::{PlanItem, PLAN_ACCESS_METHOD};
use crate::types::IndexInfo;
use anyhow::{Context, Result};
use std::collections::HashMap;
use tokio_postgres::Client;

/// What the catalog says about one index right now
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogIndex {
    pub schema: String,
    pub index: String,
    pub table: String,
    pub access_method: String,
    pub relkind: String,
    pub is_primary: bool,
    pub is_unique: bool,
    pub is_exclusion: bool,
    pub is_valid: bool,
    pub is_ready: bool,
    pub size_bytes: i64,
    pub indexdef_md5: String,
}

/// Indexes keyed by (schema, index name)
pub type CatalogMap = HashMap<(String, String), CatalogIndex>;

/// Why an index may never be part of a plan; `None` means it is eligible. A plan holds plain,
/// non-unique B-tree indexes only, and there is no option to change that.
pub fn ineligibility_reason(index: &CatalogIndex) -> Option<String> {
    if index.relkind != "i" {
        Some("it is not a physical index".into())
    } else if index.is_primary {
        Some("it is a primary key index".into())
    } else if index.is_unique {
        Some("it is a unique index".into())
    } else if index.is_exclusion {
        Some("it backs an exclusion constraint".into())
    } else if index.access_method != PLAN_ACCESS_METHOD {
        Some(format!("it is a {} index, not a B-tree", index.access_method))
    } else if is_temporary_concurrent_reindex_index(&index.index) {
        Some("it is a temporary REINDEX CONCURRENTLY index (_ccnew)".into())
    } else {
        None
    }
}

/// What `apply` does with one plan item
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Reindex it; the optional text is a warning that does not stop the run
    Run { warning: Option<String> },
    /// The database no longer matches the plan: skip, logged as `skipped_plan_drift`
    Drift(String),
    /// The index is invalid or not ready: skip, logged as `invalid_index`
    Invalid,
}

/// Compares a plan item with the catalog. `current` is `None` when no index of that name
/// exists in that schema.
pub fn classify(item: &PlanItem, current: Option<&CatalogIndex>) -> Decision {
    let Some(current) = current else {
        return Decision::Drift("the index no longer exists".into());
    };
    if current.table != item.table {
        return Decision::Drift(format!(
            "the index is on table '{}', the plan says '{}'",
            current.table, item.table
        ));
    }
    if let Some(reason) = ineligibility_reason(current) {
        return Decision::Drift(format!("it may not be reindexed from a plan: {reason}"));
    }
    if !current.indexdef_md5.eq_ignore_ascii_case(&item.indexdef_md5) {
        return Decision::Drift("the index definition has changed".into());
    }
    if !current.is_valid || !current.is_ready {
        return Decision::Invalid;
    }
    // More than 100 % bigger than planned. (An index cannot shrink by more than 100 %.)
    let warning = (item.size_bytes > 0
        && current.size_bytes > item.size_bytes.saturating_mul(2))
    .then(|| {
        format!(
            "size grew from {} to {} bytes since the plan was made",
            item.size_bytes, current.size_bytes
        )
    });
    Decision::Run { warning }
}

/// One query for any number of indexes. Names are compared as text, so an over-long name in a
/// hand-edited file is not truncated into a match.
const GET_CATALOG_INDEXES: &str = r#"
    SELECT n.nspname::text,
           i.relname::text,
           t.relname::text,
           COALESCE(am.amname::text, ''),
           i.relkind::text,
           x.indisprimary,
           x.indisunique,
           x.indisexclusion,
           x.indisvalid,
           x.indisready,
           pg_relation_size(i.oid),
           md5(pg_get_indexdef(i.oid))
    FROM unnest($1::text[], $2::text[]) AS wanted(schema_name, index_name)
    JOIN pg_namespace n ON n.nspname::text = wanted.schema_name
    JOIN pg_class i     ON i.relnamespace = n.oid AND i.relname::text = wanted.index_name
    JOIN pg_index x     ON x.indexrelid = i.oid
    JOIN pg_class t     ON t.oid = x.indrelid
    LEFT JOIN pg_am am  ON am.oid = i.relam
"#;

/// Reads the current state of the named `(schema, index)` pairs. Missing ones are absent from
/// the result.
///
/// The text of `pg_get_indexdef` depends on `search_path`, so it is pinned for this
/// transaction only; the connection's own setting is not changed.
pub async fn fetch_catalog_indexes(client: &Client, wanted: &[(&str, &str)]) -> Result<CatalogMap> {
    let schemas: Vec<&str> = wanted.iter().map(|(schema, _)| *schema).collect();
    let indexes: Vec<&str> = wanted.iter().map(|(_, index)| *index).collect();

    client
        .batch_execute("BEGIN READ ONLY; SET LOCAL search_path = pg_catalog")
        .await
        .context("Failed to start the catalog check")?;
    let rows = client.query(GET_CATALOG_INDEXES, &[&schemas, &indexes]).await;
    // End the transaction even when the query failed, so the connection stays usable
    let ended = client.batch_execute("ROLLBACK").await;
    let rows = rows.context("Failed to read the indexes from the catalog")?;
    ended.context("Failed to end the catalog check")?;

    let mut found = CatalogMap::new();
    for row in rows {
        // An index dropped while the query ran has no size or definition: treat it as missing
        let (Some(size_bytes), Some(indexdef_md5)) =
            (row.get::<_, Option<i64>>(10), row.get::<_, Option<String>>(11))
        else {
            continue;
        };
        let index = CatalogIndex {
            schema: row.get(0),
            index: row.get(1),
            table: row.get(2),
            access_method: row.get(3),
            relkind: row.get(4),
            is_primary: row.get(5),
            is_unique: row.get(6),
            is_exclusion: row.get(7),
            is_valid: row.get(8),
            is_ready: row.get(9),
            size_bytes,
            indexdef_md5,
        };
        found.insert((index.schema.clone(), index.index.clone()), index);
    }
    Ok(found)
}

/// What the workers of an `apply` run need to know about the plan
#[derive(Debug)]
pub struct PlanRun {
    pub plan_id: String,
    expected: HashMap<(String, String), PlanItem>,
}

impl PlanRun {
    pub fn new(plan_id: &str, items: &[PlanItem]) -> Self {
        Self {
            plan_id: plan_id.to_string(),
            expected: items
                .iter()
                .map(|item| ((item.schema.clone(), item.index.clone()), item.clone()))
                .collect(),
        }
    }

    /// Re-checks one index immediately before it is rebuilt. `Some` is the reason to skip it.
    /// An invalid index returns `None`: the worker's own validity check records it.
    pub async fn drift_of(&self, client: &Client, index: &IndexInfo) -> Result<Option<String>> {
        let key = (index.schema_name.clone(), index.index_name.clone());
        let Some(item) = self.expected.get(&key) else {
            return Ok(Some("it is not in the plan".into()));
        };
        let current =
            fetch_catalog_indexes(client, &[(&index.schema_name, &index.index_name)]).await?;
        Ok(match classify(item, current.get(&key)) {
            Decision::Drift(reason) => Some(reason),
            Decision::Run { .. } | Decision::Invalid => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan_file::tests::item;

    /// A catalog row that matches `item(1, "s", "t", "i")`
    fn matching() -> CatalogIndex {
        let planned = item(1, "s", "t", "i");
        CatalogIndex {
            schema: "s".into(),
            index: "i".into(),
            table: "t".into(),
            access_method: "btree".into(),
            relkind: "i".into(),
            is_primary: false,
            is_unique: false,
            is_exclusion: false,
            is_valid: true,
            is_ready: true,
            size_bytes: planned.size_bytes,
            indexdef_md5: planned.indexdef_md5,
        }
    }

    fn decide(edit: impl FnOnce(&mut CatalogIndex)) -> Decision {
        let mut current = matching();
        edit(&mut current);
        classify(&item(1, "s", "t", "i"), Some(&current))
    }

    fn drift_reason(decision: Decision) -> String {
        match decision {
            Decision::Drift(reason) => reason,
            other => panic!("expected drift, got {other:?}"),
        }
    }

    #[test]
    fn unchanged_index_runs_without_a_warning() {
        assert_eq!(decide(|_| {}), Decision::Run { warning: None });
    }

    #[test]
    fn missing_index_is_drift() {
        assert!(drift_reason(classify(&item(1, "s", "t", "i"), None)).contains("no longer exists"));
    }

    #[test]
    fn changed_definition_or_table_is_drift() {
        assert!(drift_reason(decide(|c| c.indexdef_md5 = "0".repeat(32))).contains("definition"));
        assert!(drift_reason(decide(|c| c.table = "other".into())).contains("table 'other'"));
    }

    #[test]
    fn primary_key_and_unique_indexes_are_always_rejected() {
        assert!(drift_reason(decide(|c| { c.is_primary = true; c.is_unique = true })).contains("primary key"));
        assert!(drift_reason(decide(|c| c.is_unique = true)).contains("unique"));
    }

    #[test]
    fn exclusion_non_btree_ccnew_and_partitioned_indexes_are_rejected() {
        assert!(drift_reason(decide(|c| c.is_exclusion = true)).contains("exclusion"));
        for method in ["gin", "gist", "brin", "hash", "spgist", ""] {
            assert!(drift_reason(decide(|c| c.access_method = method.into())).contains("not a B-tree"), "{method}");
        }
        assert!(drift_reason(decide(|c| c.relkind = "I".into())).contains("physical"));
        let mut leftover = matching();
        leftover.index = "i_ccnew1".into();
        assert!(ineligibility_reason(&leftover).unwrap().contains("_ccnew"));
    }

    #[test]
    fn what_the_file_says_about_the_access_method_does_not_matter() {
        let mut claimed = item(1, "s", "t", "i");
        claimed.access_method = "btree".into();
        let mut current = matching();
        current.is_primary = true;
        assert!(matches!(classify(&claimed, Some(&current)), Decision::Drift(_)));
    }

    #[test]
    fn invalid_or_not_ready_index_takes_the_invalid_path() {
        assert_eq!(decide(|c| c.is_valid = false), Decision::Invalid);
        assert_eq!(decide(|c| c.is_ready = false), Decision::Invalid);
        // An ineligible index is reported as drift even when it is also invalid
        assert!(matches!(decide(|c| { c.is_valid = false; c.is_primary = true }), Decision::Drift(_)));
    }

    #[test]
    fn growth_over_100_percent_only_warns() {
        let planned = item(1, "s", "t", "i").size_bytes;
        assert_eq!(decide(|c| c.size_bytes = planned * 2), Decision::Run { warning: None });
        assert!(matches!(decide(|c| c.size_bytes = planned * 2 + 1), Decision::Run { warning: Some(_) }));
        assert_eq!(decide(|c| c.size_bytes = 0), Decision::Run { warning: None });
    }
}
