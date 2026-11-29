use crate::logging;
use crate::types::{IndexInfo, IndexMemoryTable, IndexStatus};
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Thread-safe wrapper around IndexMemoryTable
#[derive(Debug)]
pub struct SharedIndexMemoryTable {
    inner: Arc<Mutex<IndexMemoryTable>>,
}

impl SharedIndexMemoryTable {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(IndexMemoryTable::new())),
        }
    }

    /// Initialize the memory table with indexes from database
    pub async fn initialize_with_indexes(&self, indexes: Vec<IndexInfo>) {
        let mut table = self.inner.lock().await;
        for index in indexes {
            table.add_index(index);
        }
    }

    /// Try to acquire a lock on a table and assign an index to a worker
    pub async fn try_acquire_index_for_worker(
        &self,
        worker_id: usize,
        logger: &logging::Logger,
    ) -> Option<IndexInfo> {
        let mut table = self.inner.lock().await;

        // The first pending index, in the order the run was given, whose table is not locked.
        // The map itself has no order, so the sequence number decides.
        let candidate_index_key = table
            .indexes
            .iter()
            .filter(|(_, entry)| {
                entry.status == IndexStatus::Pending
                    && !table.table_locks.contains_key(&table.get_table_key(
                        &entry.index_info.schema_name,
                        &entry.index_info.table_name,
                    ))
            })
            .min_by_key(|(_, entry)| entry.seq)
            .map(|(key, _)| key.clone());

        // Second pass: try to acquire the candidate
        if let Some(index_key) = candidate_index_key {
            // Clone the necessary data to avoid borrowing issues
            let entry_data = table.indexes.get(&index_key).map(|entry| {
                (
                    entry.index_info.schema_name.clone(),
                    entry.index_info.index_name.clone(),
                    entry.index_info.table_name.clone(),
                    entry.index_info.clone(),
                )
            });

            if let Some((schema_name, index_name, table_name, index_info)) = entry_data {
                // Try to lock the table and assign the index
                if table.lock_table(&schema_name, &table_name, worker_id) {
                    if table.assign_index_to_worker(&schema_name, &index_name, worker_id) {
                        logger.log(
                            logging::LogLevel::Info,
                            &format!(
                                "Worker {} acquired index {}.{} (table: {}.{})",
                                worker_id, schema_name, index_name, schema_name, table_name
                            ),
                        );
                        return Some(index_info);
                    } else {
                        // Failed to assign, unlock table
                        table.unlock_table(&schema_name, &table_name);
                    }
                }
            }
        }

        None
    }

    /// Release a table lock and mark index as completed
    pub async fn release_index_and_mark_completed(
        &self,
        schema_name: &str,
        index_name: &str,
        table_name: &str,
        worker_id: usize,
        logger: &logging::Logger,
    ) {
        let mut table = self.inner.lock().await;

        // Mark index as completed
        table.mark_index_completed(schema_name, index_name);

        // Unlock the table
        table.unlock_table(schema_name, table_name);

        logger.log(
            logging::LogLevel::Info,
            &format!(
                "Worker {} completed and released index {}.{} (table: {}.{})",
                worker_id, schema_name, index_name, schema_name, table_name
            ),
        );
    }

    /// Release a table lock and mark index as failed
    pub async fn release_index_and_mark_failed(
        &self,
        schema_name: &str,
        index_name: &str,
        table_name: &str,
        worker_id: usize,
        logger: &logging::Logger,
    ) {
        let mut table = self.inner.lock().await;

        // Mark index as failed
        table.mark_index_failed(schema_name, index_name);

        // Unlock the table
        table.unlock_table(schema_name, table_name);

        logger.log(
            logging::LogLevel::Info,
            &format!(
                "Worker {} failed and released index {}.{} (table: {}.{})",
                worker_id, schema_name, index_name, schema_name, table_name
            ),
        );
    }

    /// Release a table lock and mark index as skipped
    pub async fn release_index_and_mark_skipped(
        &self,
        schema_name: &str,
        index_name: &str,
        table_name: &str,
        worker_id: usize,
        logger: &logging::Logger,
    ) {
        let mut table = self.inner.lock().await;

        // Mark index as skipped
        table.mark_index_skipped(schema_name, index_name);

        // Unlock the table
        table.unlock_table(schema_name, table_name);

        logger.log(
            logging::LogLevel::Info,
            &format!(
                "Worker {} skipped and released index {}.{} (table: {}.{})",
                worker_id, schema_name, index_name, schema_name, table_name
            ),
        );
    }

    /// Marks all remaining Pending indexes as Skipped.
    /// Call only after all workers have completed to avoid races.
    pub async fn mark_all_pending_skipped(&self) {
        let mut table = self.inner.lock().await;
        table.mark_all_pending_skipped();
    }

    /// Get current statistics
    pub async fn get_statistics(&self) -> (usize, usize, usize, usize, usize) {
        let table = self.inner.lock().await;
        table.get_statistics()
    }

    /// Check if there are any pending indexes
    pub async fn has_pending_indexes(&self) -> bool {
        let table = self.inner.lock().await;
        !table.get_pending_indexes().is_empty()
    }

    /// Returns (schema_name, table_name) pairs for every index that reached Completed state.
    pub async fn get_completed_table_names(&self) -> HashSet<(String, String)> {
        let table = self.inner.lock().await;
        table
            .indexes
            .values()
            .filter(|entry| entry.status == IndexStatus::Completed)
            .map(|entry| {
                (
                    entry.index_info.schema_name.clone(),
                    entry.index_info.table_name.clone(),
                )
            })
            .collect()
    }
}

impl Clone for SharedIndexMemoryTable {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}


#[cfg(test)]
mod order_tests {
    use super::*;
    use crate::types::LogFormat;

    fn index(table: &str, name: &str) -> IndexInfo {
        IndexInfo {
            schema_name: "s".into(),
            index_name: name.into(),
            index_type: "btree".into(),
            table_name: table.into(),
            size_bytes: None,
            parent_table_name: None,
        }
    }

    fn quiet_logger() -> logging::Logger {
        logging::Logger::new("/dev/null".into(), true, LogFormat::Text)
    }

    #[tokio::test]
    async fn indexes_are_acquired_in_the_given_order() {
        // Names are deliberately not alphabetical, so neither hashing nor sorting can pass by luck
        let names: Vec<String> = (0..50).map(|i| format!("idx_{}", (i * 37) % 50)).collect();
        let table = SharedIndexMemoryTable::new();
        table
            .initialize_with_indexes(names.iter().map(|n| index(n, n)).collect())
            .await;
        let logger = quiet_logger();
        let mut taken = Vec::new();
        while let Some(info) = table.try_acquire_index_for_worker(0, &logger).await {
            table
                .release_index_and_mark_completed(&info.schema_name, &info.index_name, &info.table_name, 0, &logger)
                .await;
            taken.push(info.index_name);
        }
        assert_eq!(taken, names);
    }

    #[tokio::test]
    async fn a_locked_table_is_passed_over_for_the_next_in_order() {
        let table = SharedIndexMemoryTable::new();
        table
            .initialize_with_indexes(vec![index("a", "a1"), index("a", "a2"), index("b", "b1"), index("c", "c1")])
            .await;
        let logger = quiet_logger();
        let first = table.try_acquire_index_for_worker(0, &logger).await.unwrap();
        let second = table.try_acquire_index_for_worker(1, &logger).await.unwrap();
        assert_eq!((first.index_name.as_str(), second.index_name.as_str()), ("a1", "b1"));

        table
            .release_index_and_mark_completed("s", "a1", "a", 0, &logger)
            .await;
        let third = table.try_acquire_index_for_worker(0, &logger).await.unwrap();
        assert_eq!(third.index_name, "a2", "once its table is free, the earlier entry comes next");
    }
}
