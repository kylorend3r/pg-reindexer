use crate::logging::Logger;
use crate::types::IndexInfo;
use anyhow::{Context, Result};
use std::sync::Arc;
use tokio_postgres::Client;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub enum ReindexState {
    #[allow(dead_code)]
    Pending,
    #[allow(dead_code)]
    InProgress,
    Completed,
    Failed,
    Skipped,
}

impl std::fmt::Display for ReindexState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReindexState::Pending => write!(f, "pending"),
            ReindexState::InProgress => write!(f, "in_progress"),
            ReindexState::Completed => write!(f, "completed"),
            ReindexState::Failed => write!(f, "failed"),
            ReindexState::Skipped => write!(f, "skipped"),
        }
    }
}

// Removed from_str as it's not currently used

/// Generate a new session ID
pub fn generate_session_id() -> String {
    Uuid::new_v4().to_string()
}

/// Initialize state table with indexes for a new session
pub async fn initialize_state_table(
    client: &Client,
    indexes: &[IndexInfo],
    session_id: &str,
) -> Result<()> {
    // Clear any existing in_progress states (from previous crashed session)
    client
        .execute(
            "UPDATE reindexer.reindex_state SET state = 'pending', session_id = NULL WHERE state = 'in_progress'",
            &[],
        )
        .await
        .context("Failed to reset in_progress states")?;

    // Insert or update indexes
    for index in indexes {
        // An unfinished row left by `apply` is replaced, so that it becomes a row of this run.
        // (to_jsonb works whether or not the plan_id column exists.)
        client
            .execute(
                "DELETE FROM reindexer.reindex_state s
                 WHERE schema_name = $1 AND index_name = $2
                   AND state NOT IN ('completed', 'skipped')
                   AND to_jsonb(s) ->> 'plan_id' IS NOT NULL",
                &[&index.schema_name, &index.index_name],
            )
            .await
            .context("Failed to replace saved plan progress")?;

        let query = r#"
            INSERT INTO reindexer.reindex_state (schema_name, table_name, index_name, index_type, state, session_id)
            VALUES ($1, $2, $3, $4, 'pending', $5)
            ON CONFLICT (schema_name, index_name) 
            DO UPDATE SET 
                state = CASE 
                    WHEN reindexer.reindex_state.state IN ('completed', 'skipped') THEN reindexer.reindex_state.state
                    ELSE 'pending'
                END,
                session_id = CASE 
                    WHEN reindexer.reindex_state.state IN ('completed', 'skipped') THEN reindexer.reindex_state.session_id
                    ELSE $5
                END,
                updated_at = CURRENT_TIMESTAMP,
                table_name = EXCLUDED.table_name,
                index_type = EXCLUDED.index_type
        "#;

        client
            .execute(
                query,
                &[
                    &index.schema_name,
                    &index.table_name,
                    &index.index_name,
                    &index.index_type,
                    &session_id,
                ],
            )
            .await
            .context("Failed to insert index state")?;
    }

    Ok(())
}

/// Update state for a specific index
pub async fn update_index_state(
    client: &Client,
    schema_name: &str,
    index_name: &str,
    state: &ReindexState,
) -> Result<()> {
    let query = r#"
        UPDATE reindexer.reindex_state
        SET state = $1, updated_at = CURRENT_TIMESTAMP
        WHERE schema_name = $2 AND index_name = $3
    "#;

    client
        .execute(query, &[&state.to_string(), &schema_name, &index_name])
        .await
        .context("Failed to update index state")?;

    Ok(())
}

/// Mark index as in_progress
pub async fn mark_index_in_progress(
    client: &Client,
    schema_name: &str,
    index_name: &str,
    session_id: &str,
) -> Result<()> {
    let query = r#"
        UPDATE reindexer.reindex_state
        SET state = 'in_progress', session_id = $1, updated_at = CURRENT_TIMESTAMP
        WHERE schema_name = $2 AND index_name = $3
    "#;

    client
        .execute(query, &[&session_id, &schema_name, &index_name])
        .await
        .context("Failed to mark index as in_progress")?;

    Ok(())
}

/// Reset all in_progress indexes back to pending for a given session
/// This is used during graceful cancellation to allow resume functionality
pub async fn reset_in_progress_to_pending(
    client: &Client,
    session_id: Option<&str>,
) -> Result<usize> {
    let query = if let Some(_sid) = session_id {
        r#"
            UPDATE reindexer.reindex_state
            SET state = 'pending', updated_at = CURRENT_TIMESTAMP
            WHERE state = 'in_progress' AND session_id = $1
        "#
    } else {
        r#"
            UPDATE reindexer.reindex_state
            SET state = 'pending', updated_at = CURRENT_TIMESTAMP
            WHERE state = 'in_progress'
        "#
    };

    let rows_affected = if let Some(sid) = session_id {
        client
            .execute(query, &[&sid])
            .await
            .context("Failed to reset in_progress indexes to pending")?
    } else {
        client
            .execute(query, &[])
            .await
            .context("Failed to reset in_progress indexes to pending")?
    };

    Ok(rows_affected as usize)
}

// Removed load_pending_indexes as it's not currently used (resume now uses initialize_state_table directly)

// Removed clear_completed_states as it's not currently used

/// Clear all state for a schema (start fresh)
pub async fn clear_schema_state(client: &Client, schema_name: &str) -> Result<()> {
    let query = r#"
        DELETE FROM reindexer.reindex_state
        WHERE schema_name = $1
    "#;

    client
        .execute(query, &[&schema_name])
        .await
        .context("Failed to clear schema state")?;

    Ok(())
}

/// Clear all state for multiple schemas (start fresh)
pub async fn clear_schemas_state(client: &Client, schema_names: &[String]) -> Result<()> {
    for schema_name in schema_names {
        clear_schema_state(client, schema_name).await?;
    }
    Ok(())
}

// Removed get_state_statistics as it's not currently used

/// Check if there are any pending indexes in the state table
pub async fn has_pending_indexes(client: &Client, session_id: Option<&str>) -> Result<bool> {
    let query = if session_id.is_some() {
        "SELECT COUNT(*) FROM reindexer.reindex_state s WHERE session_id = $1 AND state IN ('pending', 'failed', 'in_progress') AND to_jsonb(s) ->> 'plan_id' IS NULL"
    } else {
        "SELECT COUNT(*) FROM reindexer.reindex_state s WHERE state IN ('pending', 'failed', 'in_progress') AND to_jsonb(s) ->> 'plan_id' IS NULL"
    };

    let rows = if let Some(sid) = session_id {
        client.query(query, &[&sid]).await
    } else {
        client.query(query, &[]).await
    }
    .context("Failed to check for pending indexes")?;

    if let Some(row) = rows.first() {
        let count: i64 = row.get(0);
        Ok(count > 0)
    } else {
        Ok(false)
    }
}

/// Load pending indexes from state table (excludes completed and skipped)
pub async fn load_pending_indexes(
    client: &Client,
    schema_name: &str,
    table_name: Option<&str>,
) -> Result<Vec<IndexInfo>> {
    // Rows were inserted in processing order, so ordering by id resumes in that same order
    let query = if table_name.is_some() {
        r#"
        SELECT schema_name, table_name, index_name, index_type
        FROM reindexer.reindex_state s
        WHERE to_jsonb(s) ->> 'plan_id' IS NULL
        AND schema_name = $1 
        AND table_name = $2
        AND state NOT IN ('completed', 'skipped')
        ORDER BY id
        "#
    } else {
        r#"
        SELECT schema_name, table_name, index_name, index_type
        FROM reindexer.reindex_state s
        WHERE to_jsonb(s) ->> 'plan_id' IS NULL
        AND schema_name = $1 
        AND state NOT IN ('completed', 'skipped')
        ORDER BY id
        "#
    };

    let rows = if let Some(table) = table_name {
        client.query(query, &[&schema_name, &table]).await
    } else {
        client.query(query, &[&schema_name]).await
    }
    .context("Failed to load pending indexes from state table")?;

    let mut indexes = Vec::new();
    for row in rows {
        indexes.push(IndexInfo {
            schema_name: row.get(0),
            table_name: row.get(1),
            index_name: row.get(2),
            index_type: row.get(3),
            size_bytes: None, // Size is not stored in state table
            parent_table_name: None, // Parent table info not stored in state table
        });
    }

    Ok(indexes)
}

/// Load pending indexes from state table for multiple schemas (excludes completed and skipped)
pub async fn load_pending_indexes_for_schemas(
    client: &Client,
    schema_names: &[String],
    table_name: Option<&str>,
) -> Result<Vec<IndexInfo>> {
    let mut all_indexes = Vec::new();
    
    for schema_name in schema_names {
        let indexes = load_pending_indexes(client, schema_name, table_name).await?;
        all_indexes.extend(indexes);
    }
    
    Ok(all_indexes)
}

// ---------------------------------------------------------------------------
// Saved progress of `apply`. Rows carry the plan id; reindex runs never resume them.
// ---------------------------------------------------------------------------

/// One saved row of a plan: which index, and whether it is finished
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanProgress {
    pub schema_name: String,
    pub index_name: String,
    pub finished: bool,
}

async fn state_table_exists(client: &Client) -> Result<bool> {
    Ok(client
        .query_one("SELECT to_regclass('reindexer.reindex_state') IS NOT NULL", &[])
        .await
        .context("Failed to check for the reindex state table")?
        .get(0))
}

/// The saved rows of `plan_id`. Read-only, and empty when there is no state table yet.
pub async fn plan_progress(client: &Client, plan_id: &str) -> Result<Vec<PlanProgress>> {
    if !state_table_exists(client).await? {
        return Ok(Vec::new());
    }
    Ok(client
        .query(
            "SELECT schema_name::text, index_name::text, state IN ('completed', 'skipped')
             FROM reindexer.reindex_state s WHERE to_jsonb(s) ->> 'plan_id' = $1",
            &[&plan_id],
        )
        .await
        .context("Failed to read saved plan progress")?
        .iter()
        .map(|row| PlanProgress {
            schema_name: row.get(0),
            index_name: row.get(1),
            finished: row.get(2),
        })
        .collect())
}

/// Plans that have unfinished rows. Read-only.
pub async fn unfinished_plan_ids(client: &Client) -> Result<Vec<String>> {
    if !state_table_exists(client).await? {
        return Ok(Vec::new());
    }
    Ok(client
        .query(
            "SELECT DISTINCT to_jsonb(s) ->> 'plan_id' FROM reindexer.reindex_state s
             WHERE to_jsonb(s) ->> 'plan_id' IS NOT NULL AND state NOT IN ('completed', 'skipped')
             ORDER BY 1",
            &[],
        )
        .await
        .context("Failed to read saved plan progress")?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// Saves the starting state of an `apply` run, in one transaction. Unlike a reindex run it
/// touches only the rows of this plan and of the indexes it is about to process.
///
/// Without `resume`, the plan starts over: its old rows go and each of `indexes` becomes a
/// pending row. With `resume`, its unfinished rows become pending again, and those in
/// `drifted` are closed as skipped.
pub async fn initialize_plan_state(
    client: &Client,
    plan_id: &str,
    session_id: &str,
    indexes: &[IndexInfo],
    drifted: &[(String, String)],
    resume: bool,
) -> Result<()> {
    client.batch_execute("BEGIN").await.context("Failed to start saving plan state")?;
    let result = write_plan_state(client, plan_id, session_id, indexes, drifted, resume).await;
    let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
    let ended = client.batch_execute(end).await;
    result?;
    ended.context("Failed to save plan state")
}

async fn write_plan_state(
    client: &Client,
    plan_id: &str,
    session_id: &str,
    indexes: &[IndexInfo],
    drifted: &[(String, String)],
    resume: bool,
) -> Result<()> {
    if resume {
        for (schema_name, index_name) in drifted {
            client
                .execute(
                    "UPDATE reindexer.reindex_state SET state = 'skipped', updated_at = CURRENT_TIMESTAMP
                     WHERE plan_id = $1 AND schema_name = $2 AND index_name = $3",
                    &[&plan_id, schema_name, index_name],
                )
                .await
                .context("Failed to close the state of a drifted index")?;
        }
        client
            .execute(
                "UPDATE reindexer.reindex_state
                 SET state = 'pending', session_id = $2, updated_at = CURRENT_TIMESTAMP
                 WHERE plan_id = $1 AND state NOT IN ('completed', 'skipped')",
                &[&plan_id, &session_id],
            )
            .await
            .context("Failed to resume plan state")?;
        return Ok(());
    }

    client
        .execute("DELETE FROM reindexer.reindex_state WHERE plan_id = $1", &[&plan_id])
        .await
        .context("Failed to clear the plan's earlier state")?;
    for index in indexes {
        client
            .execute(
                "INSERT INTO reindexer.reindex_state
                     (schema_name, table_name, index_name, index_type, state, session_id, plan_id)
                 VALUES ($1, $2, $3, $4, 'pending', $5, $6)
                 ON CONFLICT (schema_name, index_name) DO UPDATE SET
                     table_name = EXCLUDED.table_name,
                     index_type = EXCLUDED.index_type,
                     state = 'pending',
                     session_id = EXCLUDED.session_id,
                     plan_id = EXCLUDED.plan_id,
                     updated_at = CURRENT_TIMESTAMP",
                &[
                    &index.schema_name,
                    &index.table_name,
                    &index.index_name,
                    &index.index_type,
                    &session_id,
                    &plan_id,
                ],
            )
            .await
            .context("Failed to save plan state")?;
    }
    Ok(())
}

/// Resume manager for handling resume logic and session initialization
pub struct ResumeManager<'a> {
    client: &'a Client,
    logger: Arc<Logger>,
}

impl<'a> ResumeManager<'a> {
    /// Create a new ResumeManager
    pub fn new(client: &'a Client, logger: Arc<Logger>) -> Self {
        Self { client, logger }
    }

    /// Initialize session based on resume mode
    /// 
    /// # Arguments
    /// 
    /// * `resume` - Whether to resume from previous state
    /// * `schema_names` - Schema names to work with
    /// * `discover_indexes` - Function to discover indexes from database (used when starting fresh)
    /// 
    /// # Returns
    /// 
    /// Returns `Ok(Some(session_id))` if session was initialized, or an error
    pub async fn initialize_session<F, Fut>(
        &self,
        resume: bool,
        schema_names: &[String],
        discover_indexes: F,
    ) -> Result<Option<String>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Vec<IndexInfo>>>,
    {
        if resume {
            // Check if there are pending indexes in the state table
            match has_pending_indexes(&self.client, None).await {
                Ok(has_pending) => {
                    if has_pending {
                        self.logger.log(
                            crate::logging::LogLevel::Info,
                            "Resume mode: Found pending indexes in state table. Discovering all indexes and merging with state.",
                        );
                        // Generate session ID for resume
                        let session_id = generate_session_id();
                        Ok(Some(session_id))
                    } else {
                        self.logger.log(
                            crate::logging::LogLevel::Info,
                            "Resume mode: No pending indexes found. Starting fresh session.",
                        );
                        // Start fresh
                        let indexes = discover_indexes().await?;
                        let session_id = generate_session_id();
                        initialize_state_table(&self.client, &indexes, &session_id).await?;
                        Ok(Some(session_id))
                    }
                }
                Err(e) => {
                    self.logger.log(
                        crate::logging::LogLevel::Warning,
                        &format!("Failed to check for pending indexes: {}. Starting fresh session.", e),
                    );
                    // Start fresh
                    let indexes = discover_indexes().await?;
                    let session_id = generate_session_id();
                    initialize_state_table(&self.client, &indexes, &session_id).await?;
                    Ok(Some(session_id))
                }
            }
        } else {
            // Normal mode - start from zero by clearing existing state for all schemas
            if schema_names.len() == 1 {
                self.logger.log(
                    crate::logging::LogLevel::Info,
                    &format!("Starting fresh: clearing any existing state for schema '{}'", schema_names[0]),
                );
            } else {
                self.logger.log(
                    crate::logging::LogLevel::Info,
                    &format!("Starting fresh: clearing any existing state for {} schemas", schema_names.len()),
                );
            }
            
            if let Err(e) = clear_schemas_state(&self.client, schema_names).await {
                if schema_names.len() == 1 {
                    self.logger.log(
                        crate::logging::LogLevel::Warning,
                        &format!("Failed to clear existing state for schema '{}': {}", schema_names[0], e),
                    );
                } else {
                    self.logger.log(
                        crate::logging::LogLevel::Warning,
                        &format!("Failed to clear existing state for {} schemas: {}", schema_names.len(), e),
                    );
                }
            } else {
                if schema_names.len() == 1 {
                    self.logger.log(
                        crate::logging::LogLevel::Success,
                        &format!("Cleared existing state for schema '{}'", schema_names[0]),
                    );
                } else {
                    self.logger.log(
                        crate::logging::LogLevel::Success,
                        &format!("Cleared existing state for {} schemas", schema_names.len()),
                    );
                }
            }
            
            Ok(Some(generate_session_id()))
        }
    }

    /// The indexes a run would work on, determined with read-only queries (for `--dry-run`).
    ///
    /// Mirrors `initialize_session` followed by `load_or_discover_indexes` without clearing,
    /// inserting or updating any row: a preview must leave saved resume progress untouched.
    pub async fn preview_indexes<F, Fut>(
        &self,
        resume: bool,
        schema_names: &[String],
        table_name: Option<&str>,
        discover_indexes: F,
    ) -> Result<Vec<IndexInfo>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Vec<IndexInfo>>>,
    {
        if !resume {
            return discover_indexes().await;
        }
        // The state table does not exist before the first real run; that means no saved progress
        let state_table_exists: bool = self
            .client
            .query_one("SELECT to_regclass('reindexer.reindex_state') IS NOT NULL", &[])
            .await
            .context("Failed to check for the reindex state table")?
            .get(0);
        if !state_table_exists {
            return discover_indexes().await;
        }
        if has_pending_indexes(&self.client, None).await? {
            return load_pending_indexes_for_schemas(&self.client, schema_names, table_name).await;
        }
        // Nothing pending: a real run starts a new session from discovery, leaving out
        // indexes already recorded as completed or skipped
        let finished: std::collections::HashSet<(String, String)> = self
            .client
            .query(
                "SELECT schema_name::text, index_name::text FROM reindexer.reindex_state
                 WHERE state IN ('completed', 'skipped')",
                &[],
            )
            .await
            .context("Failed to read finished indexes from the state table")?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let mut indexes = discover_indexes().await?;
        indexes.retain(|i| !finished.contains(&(i.schema_name.clone(), i.index_name.clone())));
        Ok(indexes)
    }

    /// Load indexes based on resume mode
    /// 
    /// # Arguments
    /// 
    /// * `resume` - Whether to resume from previous state
    /// * `schema_names` - Schema names to work with
    /// * `table_name` - Optional table name to filter by
    /// * `discover_indexes` - Function to discover indexes from database (used in normal mode)
    /// 
    /// # Returns
    /// 
    /// Returns the list of indexes to process
    pub async fn load_or_discover_indexes<F, Fut>(
        &self,
        resume: bool,
        schema_names: &[String],
        table_name: Option<&str>,
        discover_indexes: F,
    ) -> Result<Vec<IndexInfo>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Vec<IndexInfo>>>,
    {
        if resume {
            // Resume mode: Load pending indexes from state table
            self.logger.log(
                crate::logging::LogLevel::Info,
                "Resume mode: Loading pending indexes from state table...",
            );
            
            load_pending_indexes_for_schemas(&self.client, schema_names, table_name).await
        } else {
            // Normal mode: Discover indexes from database
            discover_indexes().await
        }
    }
}
