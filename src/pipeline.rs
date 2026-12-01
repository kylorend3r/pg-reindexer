//! The execution half of a reindex run: everything that happens once the list of indexes is
//! known. The reindex run and `apply` share it, so both get the same safety checks, state
//! tracking, long-transaction handling and reporting.

use crate::config::{DEFAULT_LONG_TRANSACTION_WAIT_SECS, DEFAULT_MAX_TRANSACTION_AGE_SECS};
use crate::connection::{create_connection_ssl, set_session_parameters, ConnectionConfig};
use crate::drift::PlanRun;
use crate::types::{IndexFilterType, IndexInfo, LogStatement, LongTransactionAction, ReindexStatus};
use crate::{logging, memory_table, orchestrator, save, schema, state};
use anyhow::{Context, Result};
use std::{collections::HashSet, sync::Arc};
use tokio::signal;
use tokio_postgres::Client;

/// How a run executes, whatever chose its indexes
#[derive(Debug, Clone)]
pub struct ExecutionSettings {
    pub threads: usize,
    pub maintenance_work_mem_gb: u64,
    pub max_parallel_maintenance_workers: u64,
    pub maintenance_io_concurrency: u64,
    pub lock_timeout_seconds: u64,
    pub log_statement: LogStatement,
    pub skip_inactive_replication_slots: bool,
    pub skip_sync_replication_connection: bool,
    pub skip_active_vacuums: bool,
    pub concurrently: bool,
    pub tablespace: Option<String>,
    pub comment: bool,
    pub analyze_tables: Option<String>,
    pub clean_orphaned_indexes: bool,
    pub max_replica_lag_bytes: Option<i64>,
    pub max_replica_lag_wait_secs: Option<u64>,
    pub pacing_ms: Option<u64>,
    pub max_transaction_age_seconds: Option<u64>,
    pub long_transaction_action: Option<LongTransactionAction>,
    pub long_transaction_wait_secs: Option<u64>,
    pub resume: bool,
    pub ask_confirmation: bool,
    pub silence_mode: bool,
    pub log_file: String,
}

/// What a run works on
#[derive(Debug)]
pub struct PipelineSettings {
    pub execution: ExecutionSettings,
    pub schemas: Vec<String>,
    /// Set when the run is limited to one table; such a run uses a single thread
    pub table: Option<String>,
    pub excluded_indexes: HashSet<String>,
    pub bloat_threshold: Option<u8>,
    pub index_type: IndexFilterType,
    pub session_id: Option<String>,
    /// Set when the list comes from a plan file
    pub plan: Option<PlanPipeline>,
}

/// The extra work of a run that executes a plan file
#[derive(Debug)]
pub struct PlanPipeline {
    pub run: Arc<PlanRun>,
    /// `(schema, index)` of the plan items left out because the database no longer matches
    pub drifted: Vec<(String, String)>,
    /// The checksum of the content being run, when a modified plan was explicitly allowed
    pub modified_sha256: Option<String>,
    /// Leftover `_ccnew` indexes for `--clean-orphaned-indexes`; a plan never lists them
    pub orphan_candidates: Vec<IndexInfo>,
}

/// Reindexes `indexes` in the order given: exclusion filter, state tracking, long-transaction
/// preflight, workers, optional ANALYZE and the final summary. Returns
/// `checks::LongTransactionStop` when the long-transaction check ended the run early.
pub async fn run_pipeline(
    client: Client,
    connection_config: ConnectionConfig,
    indexes: Vec<IndexInfo>,
    settings: PipelineSettings,
    logger_arc: Arc<logging::Logger>,
) -> Result<()> {
    let execution = &settings.execution;

    logger_arc.log(
        logging::LogLevel::Info,
        &format!("Found {} indexes to process", indexes.len()),
    );

    if let Some(threshold) = settings.bloat_threshold {
        logger_arc.log(
            logging::LogLevel::Info,
            &format!(
                "Bloat threshold enabled: only reindexing indexes with bloat ratio >= {}%",
                threshold
            ),
        );
    }

    logger_arc.log(
        logging::LogLevel::Info,
        "Setting up session parameters and schema",
    );

    // Set session parameters for the main connection
    set_session_parameters(
        &client,
        execution.maintenance_work_mem_gb,
        execution.max_parallel_maintenance_workers,
        execution.maintenance_io_concurrency,
        execution.lock_timeout_seconds,
        execution.log_statement,
    )
    .await?;
    logger_arc.log_session_parameters(
        execution.maintenance_work_mem_gb,
        execution.max_parallel_maintenance_workers,
        execution.maintenance_io_concurrency,
        execution.lock_timeout_seconds,
    );

    logger_arc.log(
        logging::LogLevel::Info,
        "Checking if the schema exists to store the reindex information.",
    );
    match schema::create_index_info_table(&client).await {
        Ok(_) => {
            logger_arc.log(logging::LogLevel::Success, "Schema check passed.");
        }
        Err(e) if settings.plan.is_some() => {
            return Err(e.context("apply needs the reindexer.reindex_logbook table with its plan_id column"));
        }
        Err(e) => {
            logger_arc.log(
                logging::LogLevel::Warning,
                &format!("Failed to create or upgrade the reindex_logbook table: {:#}", e),
            );
        }
    }

    // Create reindex_state table
    logger_arc.log(
        logging::LogLevel::Info,
        "Creating reindex_state table for state tracking.",
    );
    match schema::create_reindex_state_table(&client).await {
        Ok(_) => {
            logger_arc.log(logging::LogLevel::Success, "Reindex state table created/verified.");
        }
        Err(e) if settings.plan.is_some() => {
            return Err(e.context("apply needs the reindexer.reindex_state table with its plan_id column"));
        }
        Err(e) => {
            logger_arc.log(
                logging::LogLevel::Warning,
                &format!("Failed to create or upgrade the reindex_state table: {:#}", e),
            );
        }
    }

    logger_arc.log(
        logging::LogLevel::Success,
        "Session parameters and schema setup completed",
    );

    // Note: Per-thread checks will be performed when each thread starts
    logger_arc.log(
        logging::LogLevel::Info,
        "Per-thread checks will be performed when each thread starts",
    );

    // Adjust thread count if table name is provided
    let effective_threads = if settings.table.is_some() {
        logger_arc.log(
            logging::LogLevel::Info,
            "Table name provided, setting thread count to 1 to avoid conflicts",
        );
        1
    } else {
        execution.threads
    };

    logger_arc.log(
        logging::LogLevel::Info,
        &format!(
            "Starting concurrent reindex process with {} threads",
            effective_threads
        ),
    );
    let start_time = std::time::Instant::now();

    let connection_string = Arc::new(connection_config.build_connection_string());
    let connection_string_for_cleanup = connection_string.clone();
    let connection_config_for_cleanup = connection_config.clone();
    let connection_config_for_workers = connection_config.clone();

    // Create shared memory table for index management
    let memory_table = Arc::new(memory_table::SharedIndexMemoryTable::new());

    // Create orchestrator
    let orchestrator = orchestrator::ReindexOrchestrator::new(
        client,
        logger_arc.clone(),
        connection_string.clone(),
        connection_config,
    );

    // Clean orphaned _ccnew indexes if requested
    let orphan_candidates = settings
        .plan
        .as_ref()
        .map_or(indexes.as_slice(), |plan| plan.orphan_candidates.as_slice());
    orchestrator
        .clean_orphaned_indexes(orphan_candidates, execution.clean_orphaned_indexes)
        .await?;

    // Process excluded indexes and filter indexes
    let filtered_indexes = orchestrator
        .process_and_filter_indexes(indexes, &settings.excluded_indexes, settings.index_type)
        .await?;

    // Ask for confirmation if requested (skipped in silence mode; a dry run never gets here)
    if execution.ask_confirmation && !execution.silence_mode {
        let confirmed = ask_user_confirmation(
            filtered_indexes.len(),
            settings.schemas.len(),
            settings.table.as_deref(),
        )?;
        
        if !confirmed {
            logger_arc.log(
                logging::LogLevel::Info,
                "Reindexing cancelled by user confirmation",
            );
            if !execution.silence_mode {
                println!("Reindexing cancelled by user.");
            }
            return Ok(());
        }
        
        logger_arc.log(
            logging::LogLevel::Info,
            "User confirmed proceeding with reindexing",
        );
    }

    if let Some(plan) = &settings.plan {
        let session_id = settings.session_id.as_deref().context("a plan run needs a session id")?;
        // Resume and the audit trail depend on these rows, so a failure stops the run
        state::initialize_plan_state(
            orchestrator.client(),
            &plan.run.plan_id,
            session_id,
            &filtered_indexes,
            &plan.drifted,
            execution.resume,
        )
        .await?;
        record_plan_events(orchestrator.client(), plan, settings.index_type).await?;
    } else {
        orchestrator
            .initialize_state_if_needed(execution.resume, &filtered_indexes, settings.session_id.as_deref())
            .await?;
    }

    // Re-initialize memory table with filtered indexes
    memory_table
        .initialize_with_indexes(filtered_indexes.clone())
        .await;

    // Create cancellation token for graceful shutdown
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);

    // Spawn signal handler task for SIGINT (Ctrl+C), SIGTERM, and SIGHUP
    let cancel_tx_signal = cancel_tx.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm = match signal(SignalKind::terminate()) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("Failed to listen for SIGTERM signal: {}", e);
                    // Fall back to just SIGINT
                    if let Err(e) = signal::ctrl_c().await {
                        eprintln!("Failed to listen for Ctrl+C signal: {}", e);
                    } else {
                        let _ = cancel_tx_signal.send(true);
                    }
                    return;
                }
            };

            // Try to set up SIGHUP handler (terminal close), but continue if it fails
            let mut sighup_opt = signal(SignalKind::hangup()).ok();

            if let Some(ref mut sighup) = sighup_opt {
                tokio::select! {
                    result = signal::ctrl_c() => {
                        if let Err(e) = result {
                            eprintln!("Failed to listen for Ctrl+C signal: {}", e);
                            return;
                        }
                        // SIGINT received, set cancellation flag
                        let _ = cancel_tx_signal.send(true);
                    }
                    result = sigterm.recv() => {
                        match result {
                            Some(_) => {
                                // SIGTERM received, set cancellation flag
                                let _ = cancel_tx_signal.send(true);
                            }
                            None => {
                                eprintln!("SIGTERM signal stream closed");
                            }
                        }
                    }
                    result = sighup.recv() => {
                        match result {
                            Some(_) => {
                                // SIGHUP received (terminal closed), set cancellation flag
                                let _ = cancel_tx_signal.send(true);
                            }
                            None => {
                                // SIGHUP stream closed, ignore
                            }
                        }
                    }
                }
            } else {
                // SIGHUP not available, use only SIGINT and SIGTERM
                tokio::select! {
                    result = signal::ctrl_c() => {
                        if let Err(e) = result {
                            eprintln!("Failed to listen for Ctrl+C signal: {}", e);
                            return;
                        }
                        // SIGINT received, set cancellation flag
                        let _ = cancel_tx_signal.send(true);
                    }
                    result = sigterm.recv() => {
                        match result {
                            Some(_) => {
                                // SIGTERM received, set cancellation flag
                                let _ = cancel_tx_signal.send(true);
                            }
                            None => {
                                eprintln!("SIGTERM signal stream closed");
                            }
                        }
                    }
                }
            }
        }
        #[cfg(not(unix))]
        {
            // On non-Unix systems, only handle Ctrl+C
            if let Err(e) = signal::ctrl_c().await {
                eprintln!("Failed to listen for Ctrl+C signal: {}", e);
                return;
            }
            // Signal received, set cancellation flag
            let _ = cancel_tx_signal.send(true);
        }
    });

    // Preflight long-transaction check: once, before any worker starts
    let long_txn_cache = Arc::new(crate::checks::LongTxnCache::new());
    // A plan whose every entry drifted has nothing to wait for
    if !(settings.plan.is_some() && filtered_indexes.is_empty()) {
        long_transaction_preflight(orchestrator.client(), execution, &logger_arc, &cancel_rx, &long_txn_cache).await?;
    }

    // Create worker configuration
    let worker_config = orchestrator::WorkerConfig {
        maintenance_work_mem_gb: execution.maintenance_work_mem_gb,
        max_parallel_maintenance_workers: execution.max_parallel_maintenance_workers,
        maintenance_io_concurrency: execution.maintenance_io_concurrency,
        lock_timeout_seconds: execution.lock_timeout_seconds,
        skip_inactive_replication_slots: execution.skip_inactive_replication_slots,
        skip_sync_replication_connection: execution.skip_sync_replication_connection,
        skip_active_vacuums: execution.skip_active_vacuums,
        bloat_threshold: settings.bloat_threshold,
        concurrently: execution.concurrently,
        sslmode: connection_config_for_workers.sslmode,
        ssl_ca_cert: connection_config_for_workers.ssl_ca_cert.clone(),
        ssl_client_cert: connection_config_for_workers.ssl_client_cert.clone(),
        ssl_client_key: connection_config_for_workers.ssl_client_key.clone(),
        user_index_type: settings.index_type,
        session_id: settings.session_id.clone(),
        max_replica_lag_bytes: execution.max_replica_lag_bytes,
        max_replica_lag_wait_secs: execution.max_replica_lag_wait_secs,
        pacing_ms: execution.pacing_ms.unwrap_or(10),
        log_statement: execution.log_statement,
        tablespace: execution.tablespace.clone(),
        comment: execution.comment,
        long_txn_age_secs: execution.max_transaction_age_seconds.unwrap_or(DEFAULT_MAX_TRANSACTION_AGE_SECS),
        long_txn_action: execution.long_transaction_action.unwrap_or_default(),
        long_txn_wait_secs: execution.long_transaction_wait_secs.unwrap_or(DEFAULT_LONG_TRANSACTION_WAIT_SECS),
        long_txn_cache: long_txn_cache.clone(),
        plan: settings.plan.as_ref().map(|plan| plan.run.clone()),
    };

    // Create and spawn worker tasks
    let tasks = orchestrator.create_worker_tasks(
        effective_threads,
        memory_table.clone(),
        worker_config,
        cancel_rx.clone(),
    );

    // Wait for all worker tasks to complete and collect results
    let (error_count, was_cancelled) = orchestrator
        .collect_worker_results(tasks, &cancel_rx)
        .await?;

    // Handle cancellation cleanup
    if was_cancelled || *cancel_rx.borrow() {
        logger_arc.log(
            logging::LogLevel::Warning,
            "Cancellation detected. Cleaning up state...",
        );

        // Reset in_progress indexes back to pending to allow resume
        if let Some(ref sid) = settings.session_id {
            // Create a new connection for cleanup operations
            let cleanup_client = create_connection_ssl(
                &connection_string_for_cleanup,
                &connection_config_for_cleanup.sslmode,
                connection_config_for_cleanup.ssl_ca_cert.clone(),
                connection_config_for_cleanup.ssl_client_cert.clone(),
                connection_config_for_cleanup.ssl_client_key.clone(),
                &logger_arc,
            )
            .await;

            match cleanup_client {
                Ok(client) => {
                    match state::reset_in_progress_to_pending(&client, Some(sid)).await {
                        Ok(count) => {
                            if count > 0 {
                                logger_arc.log(
                                    logging::LogLevel::Info,
                                    &format!(
                                        "Reset {} in-progress index(es) back to pending state. You can resume with --resume flag.",
                                        count
                                    ),
                                );
                            }
                        }
                        Err(e) => {
                            logger_arc.log(
                                logging::LogLevel::Warning,
                                &format!("Failed to reset in-progress indexes: {}", e),
                            );
                        }
                    }
                }
                Err(e) => {
                    logger_arc.log(
                        logging::LogLevel::Warning,
                        &format!("Failed to create connection for cleanup: {}", e),
                    );
                }
            }
        }

        let how_to_resume = if settings.plan.is_some() {
            "'apply --resume' with the same plan file"
        } else {
            "--resume flag"
        };
        if !execution.silence_mode {
            println!("\n⚠️  Reindexing cancelled. Progress has been saved. Use {} to continue.", how_to_resume);
        }
        logger_arc.log(
            logging::LogLevel::Warning,
            &format!("Reindexing cancelled by user. Use {} to continue from where it left off.", how_to_resume),
        );
    }

    // Parse --analyze-tables
    let analyze_tables: Vec<String> = execution
        .analyze_tables
        .as_deref()
        .map(|s| {
            s.split(',')
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect()
        })
        .unwrap_or_default();

    // Post-reindex ANALYZE phase — runs only when all workers finished without cancellation
    if !analyze_tables.is_empty() && !was_cancelled && !*cancel_rx.borrow() {
        let completed_tables = memory_table.get_completed_table_names().await;
        orchestrator
            .run_post_analyze(&settings.schemas, &analyze_tables, &completed_tables)
            .await;
    }

    // Get final statistics and log completion message
    orchestrator
        .finalize_and_log_completion(
            memory_table,
            start_time,
            effective_threads,
            execution.log_file.clone(),
            execution.silence_mode,
        )
        .await;

    // A worker stopped because of a long-running transaction: report it as its own failure
    if crate::checks::long_txn_stop_requested() && !was_cancelled && !*cancel_rx.borrow() {
        return Err(crate::checks::LongTransactionStop(
            "Run stopped by the long-running transaction check; remaining indexes were marked skipped and can be picked up with --resume".to_string(),
        )
        .into());
    }

    // Return error if there were worker errors and not cancelled
    if error_count > 0 && !was_cancelled && !*cancel_rx.borrow() {
        return Err(anyhow::anyhow!(
            "Reindexing completed with {} worker error(s)",
            error_count
        ));
    }

    Ok(())
}

/// Writes the logbook rows that come from the plan itself: an accepted modification, and the
/// entries left out because of drift
async fn record_plan_events(
    client: &Client,
    plan: &PlanPipeline,
    index_type: IndexFilterType,
) -> Result<()> {
    let row = |schema_name: &str, index_name: &str, reindex_status| save::IndexData {
        schema_name: schema_name.to_string(),
        index_name: index_name.to_string(),
        index_type: index_type.to_string(),
        reindex_status,
        before_size: None,
        after_size: None,
        size_change: None,
        reindex_duration: None,
        plan_id: Some(plan.run.plan_id.clone()),
    };
    if plan.modified_sha256.is_some() {
        // About the whole run, not one index
        save::save_index_info(client, &row("*", "*", ReindexStatus::PlanOverride)).await?;
    }
    for (schema_name, index_name) in &plan.drifted {
        save::save_index_info(client, &row(schema_name, index_name, ReindexStatus::SkippedPlanDrift)).await?;
    }
    Ok(())
}

/// Ask user for confirmation before proceeding with reindexing
/// Returns Ok(true) if user confirms, Ok(false) if user declines
fn ask_user_confirmation(
    index_count: usize,
    schema_count: usize,
    table_name: Option<&str>,
) -> Result<bool> {
    println!("\n═══════════════════════════════════════════════════════════");
    println!("  REINDEXING CONFIRMATION");
    println!("═══════════════════════════════════════════════════════════");
    
    if let Some(table) = table_name {
        if schema_count == 1 {
            println!("  Schema: 1");
        } else {
            println!("  Schemas: {}", schema_count);
        }
        println!("  Table: {}", table);
    } else {
        if schema_count == 1 {
            println!("  Schema: 1");
        } else {
            println!("  Schemas: {}", schema_count);
        }
    }
    println!("  Indexes to reindex: {}", index_count);
    println!("═══════════════════════════════════════════════════════════");
    print!("  Proceed with reindexing? [y/N]: ");
    
    // Flush stdout to ensure the prompt is displayed immediately
    use std::io::Write;
    std::io::stdout().flush().context("Failed to flush stdout")?;
    
    let mut input = String::new();
    std::io::stdin()
        .read_line(&mut input)
        .context("Failed to read user input")?;
    
    let trimmed = input.trim().to_lowercase();
    Ok(trimmed == "y" || trimmed == "yes")
}

/// Runs the long-transaction check once before workers start.
/// `warn` logs and continues, `wait` pauses until the transactions end or the wait limit is hit,
/// `abort` (or a wait that gives up) returns `LongTransactionStop` and nothing is reindexed.
async fn long_transaction_preflight(
    client: &tokio_postgres::Client,
    execution: &ExecutionSettings,
    logger: &Arc<logging::Logger>,
    cancel_rx: &tokio::sync::watch::Receiver<bool>,
    cache: &crate::checks::LongTxnCache,
) -> Result<()> {
    use crate::checks::{self, LongTxnDecision};
    let age = execution.max_transaction_age_seconds.unwrap_or(DEFAULT_MAX_TRANSACTION_AGE_SECS);
    if age == 0 {
        return Ok(());
    }
    let action = execution.long_transaction_action.unwrap_or_default();
    let limit = execution.long_transaction_wait_secs.unwrap_or(DEFAULT_LONG_TRANSACTION_WAIT_SECS);
    let mut wait_started: Option<std::time::Instant> = None;

    loop {
        let report = match cache
            .get_or_fetch(checks::LONG_TXN_CACHE_TTL, || checks::get_long_running_transactions(client, age))
            .await
        {
            Ok(report) => report,
            Err(e) => {
                logger.log(
                    logging::LogLevel::Warning,
                    &format!("Long-transaction check failed, continuing without it: {}", e),
                );
                return Ok(());
            }
        };
        let waited = wait_started.map(|t| t.elapsed().as_secs()).unwrap_or(0);
        match checks::decide_long_txn(action, &report, waited, limit) {
            LongTxnDecision::Proceed => return Ok(()),
            LongTxnDecision::Warn(lines) => {
                for line in lines {
                    logger.log(logging::LogLevel::Warning, &format!("Long-running transaction: {}", line));
                }
                return Ok(());
            }
            LongTxnDecision::Wait => {
                if wait_started.is_none() {
                    wait_started = Some(std::time::Instant::now());
                    logger.log(
                        logging::LogLevel::Warning,
                        &format!(
                            "Long-running transactions found; waiting for them to end before starting (action: wait, limit {}s)",
                            limit
                        ),
                    );
                    for line in checks::describe_report(&report, checks::LONG_TXN_LIST_LIMIT) {
                        logger.log(logging::LogLevel::Warning, &format!("Long-running transaction: {}", line));
                    }
                }
                if *cancel_rx.borrow() {
                    return Ok(());
                }
                tokio::time::sleep(std::time::Duration::from_millis(crate::index_operations::LONG_TXN_POLL_MS)).await;
            }
            LongTxnDecision::Stop(lines) => {
                logger.log(
                    logging::LogLevel::Error,
                    &format!(
                        "Long-running transactions block the rebuild (action: {}, waited {}s); refusing to start. Nothing was reindexed; use --resume after they end",
                        action, waited
                    ),
                );
                for line in lines {
                    logger.log(logging::LogLevel::Error, &format!("Long-running transaction: {}", line));
                }
                checks::request_long_txn_stop();
                return Err(checks::LongTransactionStop(
                    "Long-running transaction check stopped the run before any index was reindexed".to_string(),
                )
                .into());
            }
        }
    }
}

/// Dry run: reports what the long-transaction check finds and what the real run would do.
pub async fn dry_run_long_transaction_report(
    client: &tokio_postgres::Client,
    execution: &ExecutionSettings,
    logger: &Arc<logging::Logger>,
) {
    use crate::checks::{self, LongTxnDecision};
    let age = execution.max_transaction_age_seconds.unwrap_or(DEFAULT_MAX_TRANSACTION_AGE_SECS);
    if age == 0 {
        logger.log(logging::LogLevel::Info, "Long-transaction check: off (--max-transaction-age-seconds 0)");
        return;
    }
    let action = execution.long_transaction_action.unwrap_or_default();
    let limit = execution.long_transaction_wait_secs.unwrap_or(DEFAULT_LONG_TRANSACTION_WAIT_SECS);
    let report = match checks::get_long_running_transactions(client, age).await {
        Ok(report) => report,
        Err(e) => {
            logger.log(logging::LogLevel::Warning, &format!("Long-transaction check failed: {}", e));
            return;
        }
    };
    match checks::decide_long_txn(action, &report, 0, limit) {
        LongTxnDecision::Proceed => logger.log(
            logging::LogLevel::Info,
            &format!("Long-transaction check: no transaction older than {}s found", age),
        ),
        LongTxnDecision::Warn(lines) => {
            logger.log(logging::LogLevel::Info, "Long-transaction check (dry run): a real run would warn and continue:");
            for line in lines {
                logger.log(logging::LogLevel::Info, &format!("  {}", line));
            }
        }
        LongTxnDecision::Wait => {
            logger.log(logging::LogLevel::Info, &format!("Long-transaction check (dry run): a real run would wait up to {}s:", limit));
            for line in checks::describe_report(&report, checks::LONG_TXN_LIST_LIMIT) {
                logger.log(logging::LogLevel::Info, &format!("  {}", line));
            }
        }
        LongTxnDecision::Stop(lines) => {
            logger.log(logging::LogLevel::Info, "Long-transaction check (dry run): a real run would stop before reindexing:");
            for line in lines {
                logger.log(logging::LogLevel::Info, &format!("  {}", line));
            }
        }
    }
}
