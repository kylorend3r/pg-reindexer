//! The `apply` subcommand: reindex exactly what a plan file lists, in its order, after
//! checking that the database still matches what the plan was made from.
//!
//! The file is only a list of names and expectations. Every statement is built by the tool,
//! and what an index is gets read from the catalog, never taken from the file.

use crate::checks::{LongTransactionStop, LONG_TXN_EXIT_CODE};
use crate::config::APPLY_CONFIG_KEYS;
use crate::connection::{create_connection_ssl, get_system_identifier, ConnectionConfig};
use crate::drift::{classify, fetch_catalog_indexes, CatalogMap, Decision, PlanRun};
use crate::index_operations::{is_temporary_concurrent_reindex_index, preview_bloat_filter};
use crate::logging::{LogLevel, Logger};
use crate::pipeline::{
    dry_run_long_transaction_report, run_pipeline, ExecutionSettings, PipelineSettings,
    PlanPipeline,
};
use crate::plan_file::{PlanFile, PlanItem, BLOAT_METHOD};
use crate::types::{IndexFilterType, IndexInfo, LogFormat, LogStatement, LongTransactionAction, SslMode};
use crate::{queries, state, validation};
use anyhow::{Context, Result};
use clap::{parser::ValueSource, ArgAction, ArgMatches};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use tokio_postgres::Client;

/// What to do with plan items the database no longer matches
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnDrift {
    /// Leave those items out and run the rest
    #[default]
    Skip,
    /// Stop before any work starts
    Abort,
}

impl std::str::FromStr for OnDrift {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "skip" => Ok(OnDrift::Skip),
            "abort" => Ok(OnDrift::Abort),
            _ => Err(format!("Invalid on-drift value '{s}'. Must be one of: skip, abort")),
        }
    }
}

const DEFAULT_MAX_PLAN_AGE_HOURS: u64 = 168;

/// CLI arguments for the `apply` subcommand
#[derive(clap::Args, Debug)]
#[command(about = "Reindex exactly what a plan file lists, after checking the database still matches it")]
pub struct ApplyArgs {
    #[arg(long, value_name = "FILE", help = "Plan file written by 'plan --format plan'")]
    pub plan: String,

    // Plan checks
    #[arg(
        long,
        value_name = "HOURS",
        default_value_t = DEFAULT_MAX_PLAN_AGE_HOURS,
        help = "Refuse a plan generated more than this many hours ago. 0 turns the limit off."
    )]
    pub max_plan_age_hours: u64,

    #[arg(
        long,
        value_name = "ACTION",
        default_value = "skip",
        value_parser = clap::value_parser!(OnDrift),
        help = "When the database no longer matches a plan item: 'skip' it and run the rest, or 'abort' before any work starts"
    )]
    pub on_drift: OnDrift,

    #[arg(long, value_name = "UUID", help = "Refuse a plan with a different plan_id")]
    pub expect_plan_id: Option<String>,

    #[arg(
        long,
        value_name = "HEX",
        help = "Refuse a plan whose content does not have this SHA-256 (as printed by 'plan'), for example the one in an approved change ticket"
    )]
    pub expect_sha256: Option<String>,

    #[arg(
        long,
        help = "Run a plan that was edited after it was made. Logged as a warning and recorded in the logbook. Every item is still checked against the catalog."
    )]
    pub allow_modified_plan: bool,

    // Connection
    #[arg(short = 'H', long, help = "Host to connect to PostgreSQL")]
    pub host: Option<String>,
    #[arg(short, long, help = "Port to connect to PostgreSQL")]
    pub port: Option<u16>,
    #[arg(short, long, help = "Database name; must be the database the plan was made in")]
    pub database: Option<String>,
    #[arg(short = 'U', long, help = "Username for the PostgreSQL user")]
    pub username: Option<String>,
    #[arg(
        short = 'P',
        long,
        help = "Password for the PostgreSQL user. INSECURE: prefer PG_PASSWORD env var"
    )]
    pub password: Option<String>,
    #[arg(
        long,
        default_value = "disable",
        value_parser = clap::value_parser!(SslMode),
        help = "SSL mode: disable, require, verify-ca, verify-full"
    )]
    pub sslmode: SslMode,
    #[arg(long, help = "Path to CA certificate file (.pem)")]
    pub ssl_ca_cert: Option<String>,
    #[arg(long, help = "Path to client certificate file (.pem)")]
    pub ssl_client_cert: Option<String>,
    #[arg(long, help = "Path to client private key file (.pem)")]
    pub ssl_client_key: Option<String>,
    #[arg(short = 'C', long, value_name = "FILE", help = "Path to TOML configuration file")]
    pub config: Option<String>,

    // Execution
    #[arg(short = 'f', long, help = "Check the plan and show what would run, without writing anything")]
    pub dry_run: bool,
    #[arg(short = 'n', long, default_value_t = 2, help = "Number of concurrent threads (max: 32)")]
    pub threads: usize,
    #[arg(short = 'i', long, help = "Skip checking inactive replication slots")]
    pub skip_inactive_replication_slots: bool,
    #[arg(short = 'r', long, help = "Skip checking sync replication connections")]
    pub skip_sync_replication_connection: bool,
    #[arg(long, help = "Skip checking active vacuum processes")]
    pub skip_active_vacuums: bool,
    #[arg(long, help = "Pause new index acquisitions when replica lag exceeds this many bytes")]
    pub max_replica_lag_bytes: Option<i64>,
    #[arg(long, help = "How long to wait for replica lag to drop before stopping (default: 1800)")]
    pub max_replica_lag_wait_secs: Option<u64>,
    #[arg(long, help = "Delay before each index acquisition in milliseconds (default: 10)")]
    pub pacing_ms: Option<u64>,
    #[arg(long, value_name = "SECONDS", help = "Transactions open longer than this are long-running (default: 1800; 0 turns the check off)")]
    pub max_transaction_age_seconds: Option<u64>,
    #[arg(
        long,
        value_name = "ACTION",
        value_parser = clap::value_parser!(LongTransactionAction),
        help = "When a long-running transaction is found: wait (default), warn, abort"
    )]
    pub long_transaction_action: Option<LongTransactionAction>,
    #[arg(long, value_name = "SECONDS", help = "With action wait: give up after this long (default: 60)")]
    pub long_transaction_wait_secs: Option<u64>,
    #[arg(short = 'w', long, default_value_t = 1, help = "Maximum maintenance work mem in GB (max: 32)")]
    pub maintenance_work_mem_gb: u64,
    #[arg(short = 'x', long, default_value_t = 2, help = "Maximum parallel maintenance workers (0 = PostgreSQL default)")]
    pub max_parallel_maintenance_workers: u64,
    #[arg(short = 'c', long, default_value_t = 10, help = "Maintenance IO concurrency")]
    pub maintenance_io_concurrency: u64,
    #[arg(long, default_value_t = 0, help = "Lock timeout in seconds (0 = no timeout)")]
    pub lock_timeout_seconds: u64,
    #[arg(
        long,
        default_value = "all",
        value_parser = clap::value_parser!(LogStatement),
        help = "PostgreSQL log_statement session setting: all, none, ddl, mod"
    )]
    pub log_statement: LogStatement,
    #[arg(short = 'l', long, default_value = "reindexer.log", help = "Log file path")]
    pub log_file: String,
    #[arg(long, default_value = "text", value_parser = clap::value_parser!(LogFormat), help = "Log format: text or json")]
    pub log_format: LogFormat,
    #[arg(
        long,
        default_value = "true",
        action = ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        help = "Use REINDEX INDEX CONCURRENTLY. Set to false for offline reindexing."
    )]
    pub concurrently: bool,
    #[arg(long, help = "Drop invalid _ccnew indexes left on the plan's tables before starting")]
    pub clean_orphaned_indexes: bool,
    #[arg(long, help = "Rebuild indexes onto this tablespace (PostgreSQL 14+)")]
    pub tablespace: Option<String>,
    #[arg(long, help = "Continue an interrupted apply of the same plan")]
    pub resume: bool,
    #[arg(long, help = "Add a COMMENT ON INDEX after each successful reindex")]
    pub comment: bool,
    #[arg(long, help = "Only print startup and completion messages to the terminal")]
    pub silence_mode: bool,
    #[arg(long, help = "Ask for confirmation before reindexing")]
    pub ask_confirmation: bool,
    #[arg(long, help = "Comma-separated table names to ANALYZE after reindexing")]
    pub analyze_tables: Option<String>,

    // Selection options of the other commands, declared so that using one gets a clear
    // refusal: the plan is the selection
    #[arg(short = 's', long, hide = true, conflicts_with = "plan")]
    schema: Option<String>,
    #[arg(long, hide = true, conflicts_with = "plan", num_args = 0)]
    discover_all_schemas: Option<Option<String>>,
    #[arg(short = 't', long, hide = true, conflicts_with = "plan")]
    table: Option<String>,
    #[arg(long, hide = true, conflicts_with = "plan")]
    index_type: Option<String>,
    #[arg(long, hide = true, conflicts_with = "plan")]
    min_size_gb: Option<String>,
    #[arg(short = 'm', long, hide = true, conflicts_with = "plan")]
    max_size_gb: Option<String>,
    #[arg(long, hide = true, conflicts_with = "plan")]
    exclude_indexes: Option<String>,
    #[arg(long, hide = true, conflicts_with = "plan")]
    reindex_only_bloated: Option<String>,
    #[arg(long, hide = true, conflicts_with = "plan")]
    order_by_size: Option<String>,
    #[arg(long, hide = true, conflicts_with = "plan", num_args = 0)]
    include_partitions: Option<Option<String>>,
    #[arg(long, hide = true, conflicts_with = "plan")]
    sort_by: Option<String>,
}

/// Keys of a shared configuration file that choose indexes. `apply` ignores them and says so,
/// so that nobody believes an exclusion list still protects an index.
const SELECTION_CONFIG_KEYS: &[&str] = &[
    "schema",
    "discover-all-schemas",
    "table",
    "index-type",
    "min-size-gb",
    "max-size-gb",
    "exclude-indexes",
    "reindex-only-bloated",
    "order-by-size",
    "include-partitions",
    "sort-by",
];

/// TOML config subset recognised by `apply`
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ApplyConfig {
    host: Option<String>,
    port: Option<u16>,
    database: Option<String>,
    username: Option<String>,
    password: Option<String>,
    sslmode: Option<String>,
    ssl_ca_cert: Option<String>,
    ssl_client_cert: Option<String>,
    ssl_client_key: Option<String>,
    dry_run: Option<bool>,
    threads: Option<usize>,
    skip_inactive_replication_slots: Option<bool>,
    skip_sync_replication_connection: Option<bool>,
    skip_active_vacuums: Option<bool>,
    max_replica_lag_bytes: Option<i64>,
    max_replica_lag_wait_secs: Option<u64>,
    pacing_ms: Option<u64>,
    max_transaction_age_seconds: Option<u64>,
    long_transaction_action: Option<String>,
    long_transaction_wait_secs: Option<u64>,
    maintenance_work_mem_gb: Option<u64>,
    max_parallel_maintenance_workers: Option<u64>,
    maintenance_io_concurrency: Option<u64>,
    lock_timeout_seconds: Option<u64>,
    log_statement: Option<String>,
    log_file: Option<String>,
    log_format: Option<String>,
    concurrently: Option<bool>,
    clean_orphaned_indexes: Option<bool>,
    tablespace: Option<String>,
    resume: Option<bool>,
    comment: Option<bool>,
    silence_mode: Option<bool>,
    ask_confirmation: Option<bool>,
    analyze_tables: Option<String>,
    max_plan_age_hours: Option<u64>,
    on_drift: Option<String>,
}

/// Applies the configuration file. A value typed on the command line always wins. A value the
/// file gets wrong is an error: silently falling back to a default could change what runs.
fn merge_apply_config(cfg: ApplyConfig, mut args: ApplyArgs, matches: &ArgMatches) -> Result<ApplyArgs> {
    let from_cli = |id: &str| matches.value_source(id) == Some(ValueSource::CommandLine);

    macro_rules! fill_optional {
        ($($field:ident),*) => {$(
            if args.$field.is_none() {
                args.$field = cfg.$field;
            }
        )*};
    }
    macro_rules! replace_default {
        ($($field:ident),*) => {$(
            if !from_cli(stringify!($field))
                && let Some(value) = cfg.$field
            {
                args.$field = value;
            }
        )*};
    }
    macro_rules! replace_parsed {
        ($($field:ident),*) => {$(
            if !from_cli(stringify!($field))
                && let Some(text) = &cfg.$field
            {
                args.$field = text.parse().map_err(|e: String| anyhow::anyhow!(e))?;
            }
        )*};
    }

    fill_optional!(
        host, port, database, username, ssl_ca_cert, ssl_client_cert, ssl_client_key,
        max_replica_lag_bytes, max_replica_lag_wait_secs, pacing_ms, max_transaction_age_seconds,
        long_transaction_wait_secs, tablespace, analyze_tables
    );
    replace_default!(
        dry_run, threads, skip_inactive_replication_slots, skip_sync_replication_connection,
        skip_active_vacuums, maintenance_work_mem_gb, max_parallel_maintenance_workers,
        maintenance_io_concurrency, lock_timeout_seconds, log_file, concurrently,
        clean_orphaned_indexes, resume, comment, silence_mode, ask_confirmation,
        max_plan_age_hours
    );
    replace_parsed!(sslmode, log_statement, log_format, on_drift);

    if args.password.is_none() {
        // `${VAR}` takes the value from the environment, as in the reindex run
        args.password = cfg.password.and_then(|value| {
            match value.strip_prefix("${").and_then(|v| v.strip_suffix('}')) {
                Some(name) => std::env::var(name).ok(),
                None => Some(value),
            }
        });
    }
    if args.long_transaction_action.is_none()
        && let Some(text) = &cfg.long_transaction_action
    {
        args.long_transaction_action = Some(text.parse().map_err(|e: String| anyhow::anyhow!(e))?);
    }
    Ok(args)
}

/// Reads the configuration file; returns the settings and the warnings to log
fn load_apply_config(path: &str) -> Result<(ApplyConfig, Vec<String>)> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("Failed to read configuration file: {path}"))?;
    let config: ApplyConfig = toml::from_str(&content)
        .with_context(|| format!("Failed to parse TOML configuration file: {path}"))?;

    let known: Vec<&str> = crate::config::CONFIG_FILE_KEYS
        .iter()
        .chain(crate::plan::PLAN_CONFIG_KEYS)
        .chain(APPLY_CONFIG_KEYS)
        .copied()
        .collect();
    let mut warnings: Vec<String> = crate::config::find_unknown_config_keys(&content, &known)
        .iter()
        .map(|unknown| crate::config::unknown_key_warning(path, unknown))
        .collect();
    let table: toml::Table = toml::from_str(&content).unwrap_or_default();
    let ignored: Vec<&str> = SELECTION_CONFIG_KEYS
        .iter()
        .copied()
        .filter(|key| table.contains_key(*key))
        .collect();
    if !ignored.is_empty() {
        warnings.push(format!(
            "apply ignores these selection settings from '{path}', because the plan is the selection: {}",
            ignored.join(", ")
        ));
    }
    Ok((config, warnings))
}

/// A plan that passed every check that needs no database
#[derive(Debug)]
struct VerifiedPlan {
    plan: PlanFile,
    /// The checksum of the content, set when it differs from the file's and that was allowed
    modified_sha256: Option<String>,
}

/// Step 1: checksum, expectations and age. Runs before any connection is made.
fn verify_plan(plan: PlanFile, args: &ApplyArgs, now: chrono::DateTime<chrono::Utc>) -> Result<VerifiedPlan> {
    // Always computed from the content. The sha256 written in the file proves nothing about
    // what was approved: an edit can leave it in place.
    let actual = plan.content_sha256()?;
    let modified = !actual.eq_ignore_ascii_case(&plan.sha256);
    if modified && !args.allow_modified_plan {
        anyhow::bail!(
            "Checksum mismatch: the plan was changed after it was made (file says {}, content is {actual}). \
             Make a new plan, or review the changes and use --allow-modified-plan.",
            plan.sha256
        );
    }
    if let Some(expected) = &args.expect_plan_id
        && !expected.eq_ignore_ascii_case(&plan.plan_id)
    {
        anyhow::bail!("--expect-plan-id mismatch: expected {expected}, the plan is {}", plan.plan_id);
    }
    if let Some(expected) = &args.expect_sha256
        && !expected.eq_ignore_ascii_case(&actual)
    {
        anyhow::bail!("--expect-sha256 mismatch: expected {expected}, the plan's content is {actual}");
    }
    // apply compares current bloat with the plan's threshold, which only means something with
    // the estimator the threshold was chosen for
    if plan.selection.reindex_only_bloated.is_some() && plan.selection.bloat_method != BLOAT_METHOD {
        anyhow::bail!(
            "The plan has a bloat threshold for the estimator '{}', which this build does not have \
             (it uses '{BLOAT_METHOD}'). Make a new plan.",
            plan.selection.bloat_method
        );
    }
    plan.check_age(now, args.max_plan_age_hours)?;
    Ok(VerifiedPlan { plan, modified_sha256: modified.then_some(actual) })
}

/// Step 2: refuses a server or database the plan was not made for
async fn check_target(client: &Client, plan: &PlanFile) -> Result<()> {
    let row = client
        .query_one(
            "SELECT pg_is_in_recovery(), current_database()::text, current_setting('server_version_num')::int",
            &[],
        )
        .await
        .context("Failed to inspect the server")?;
    let (in_recovery, database, version): (bool, String, i32) = (row.get(0), row.get(1), row.get(2));

    if in_recovery {
        anyhow::bail!("The server is in recovery (a standby). Run apply against the primary.");
    }
    let identifier = get_system_identifier(client).await?;
    if identifier != plan.source.system_identifier {
        anyhow::bail!(
            "Wrong cluster: the plan was made on system identifier {}, this server is {identifier}",
            plan.source.system_identifier
        );
    }
    if major_version(version) != major_version(plan.source.server_version_num) {
        anyhow::bail!(
            "PostgreSQL major version mismatch: the plan was made on {}, this server is {}. Make a new plan.",
            major_version(plan.source.server_version_num),
            major_version(version)
        );
    }
    if database != plan.source.database {
        anyhow::bail!(
            "Wrong database: the plan was made in '{}', connected to '{database}'. Use --database.",
            plan.source.database
        );
    }
    Ok(())
}

fn major_version(server_version_num: i32) -> i32 {
    server_version_num / 10_000
}

/// The plan items a `--resume` still has to do, in plan order
async fn unfinished_items(client: &Client, plan: &PlanFile) -> Result<Vec<PlanItem>> {
    let saved = state::plan_progress(client, &plan.plan_id).await?;
    if saved.is_empty() {
        let others = state::unfinished_plan_ids(client).await?;
        if others.is_empty() {
            anyhow::bail!(
                "No saved progress for plan {}. Run apply without --resume.",
                plan.plan_id
            );
        }
        anyhow::bail!(
            "No saved progress for plan {}. The unfinished progress in this database belongs to a \
             different plan: {}. Resume with that plan's file, or run apply without --resume.",
            plan.plan_id,
            others.join(", ")
        );
    }
    let unfinished: HashSet<(String, String)> = saved
        .into_iter()
        .filter(|row| !row.finished)
        .map(|row| (row.schema_name, row.index_name))
        .collect();
    Ok(plan
        .items
        .iter()
        .filter(|item| unfinished.contains(&(item.schema.clone(), item.index.clone())))
        .cloned()
        .collect())
}

/// Step 3's result: what runs, what is left out, and why
#[derive(Debug, Default)]
struct DriftReport {
    /// In plan order. Includes invalid indexes, which the workers record as `invalid_index`.
    to_run: Vec<IndexInfo>,
    /// The subset of `to_run` that will actually be rebuilt
    to_rebuild: Vec<IndexInfo>,
    drifted: Vec<(String, String)>,
    skip_count: usize,
    messages: Vec<(LogLevel, String)>,
}

fn check_drift(items: &[PlanItem], catalog: &CatalogMap) -> DriftReport {
    let mut report = DriftReport::default();
    for item in items {
        let current = catalog.get(&(item.schema.clone(), item.index.clone()));
        let name = format!("{}.{}", item.schema, item.index);
        let info = IndexInfo {
            schema_name: item.schema.clone(),
            index_name: item.index.clone(),
            table_name: item.table.clone(),
            index_type: current.map_or_else(|| item.access_method.clone(), |c| c.access_method.clone()),
            size_bytes: current.map(|c| c.size_bytes),
            parent_table_name: None,
        };
        match classify(item, current) {
            Decision::Run { warning } => {
                if let Some(warning) = warning {
                    report.messages.push((LogLevel::Warning, format!("{name}: {warning}")));
                }
                report.to_run.push(info.clone());
                report.to_rebuild.push(info);
            }
            Decision::Invalid => {
                report.skip_count += 1;
                report.messages.push((
                    LogLevel::Warning,
                    format!("{name} is invalid and will not be rebuilt"),
                ));
                report.to_run.push(info);
            }
            Decision::Drift(reason) => {
                report.skip_count += 1;
                report.messages.push((
                    LogLevel::Warning,
                    format!("Plan drift, skipping {name}: {reason}"),
                ));
                report.drifted.push((item.schema.clone(), item.index.clone()));
            }
        }
    }
    report
}

/// Invalid `_ccnew` indexes on the plan's tables. Only invalid ones: a plan run never drops
/// an index that is in use.
async fn find_orphaned_indexes(client: &Client, items: &[PlanItem]) -> Result<Vec<IndexInfo>> {
    let tables: BTreeSet<(&str, &str)> = items
        .iter()
        .map(|item| (item.schema.as_str(), item.table.as_str()))
        .collect();
    let (schemas, names): (Vec<&str>, Vec<&str>) = tables.into_iter().unzip();
    Ok(client
        .query(queries::GET_INVALID_INDEXES_ON_TABLES, &[&schemas, &names])
        .await
        .context("Failed to look for orphaned indexes")?
        .iter()
        .map(|row| IndexInfo {
            schema_name: row.get(0),
            index_name: row.get(1),
            table_name: row.get(2),
            index_type: row.get(3),
            size_bytes: None,
            parent_table_name: None,
        })
        .filter(|index| is_temporary_concurrent_reindex_index(&index.index_name))
        .collect())
}

fn execution_settings(args: &ApplyArgs) -> ExecutionSettings {
    ExecutionSettings {
        threads: args.threads,
        maintenance_work_mem_gb: args.maintenance_work_mem_gb,
        max_parallel_maintenance_workers: args.max_parallel_maintenance_workers,
        maintenance_io_concurrency: args.maintenance_io_concurrency,
        lock_timeout_seconds: args.lock_timeout_seconds,
        log_statement: args.log_statement,
        skip_inactive_replication_slots: args.skip_inactive_replication_slots,
        skip_sync_replication_connection: args.skip_sync_replication_connection,
        skip_active_vacuums: args.skip_active_vacuums,
        concurrently: args.concurrently,
        tablespace: args.tablespace.clone(),
        comment: args.comment,
        analyze_tables: args.analyze_tables.clone(),
        clean_orphaned_indexes: args.clean_orphaned_indexes,
        max_replica_lag_bytes: args.max_replica_lag_bytes,
        max_replica_lag_wait_secs: args.max_replica_lag_wait_secs,
        pacing_ms: args.pacing_ms,
        max_transaction_age_seconds: args.max_transaction_age_seconds,
        long_transaction_action: args.long_transaction_action,
        long_transaction_wait_secs: args.long_transaction_wait_secs,
        resume: args.resume,
        ask_confirmation: args.ask_confirmation,
        silence_mode: args.silence_mode,
        log_file: args.log_file.clone(),
    }
}

/// Entry point for the `apply` subcommand. `flags_before_subcommand` names the options that
/// were typed before `apply`, where they would have no effect.
pub async fn run_apply(
    mut args: ApplyArgs,
    matches: &ArgMatches,
    flags_before_subcommand: &[String],
) -> Result<()> {
    // Checked first: ignoring a misplaced --dry-run would turn a preview into a real run
    if !flags_before_subcommand.is_empty() {
        anyhow::bail!(
            "Put options after 'apply'. Not accepted before it: {}",
            flags_before_subcommand.join(", ")
        );
    }
    if args.password.is_some() {
        eprintln!(
            "Warning: passing --password on the command line is insecure \
             (visible in process list and shell history). \
             Use the PG_PASSWORD environment variable instead."
        );
    }

    let mut config_warnings = Vec::new();
    if let Some(path) = args.config.clone() {
        let (config, warnings) = load_apply_config(&path)?;
        config_warnings = warnings;
        args = merge_apply_config(config, args, matches)?;
    }
    validation::validate_arguments(None, args.maintenance_work_mem_gb, 0, 0)?;

    // 1. Offline checks, before any connection
    let verified = verify_plan(PlanFile::read(&args.plan)?, &args, chrono::Utc::now())?;

    let logger = Arc::new(Logger::new(args.log_file.clone(), args.silence_mode, args.log_format));
    let warn = |message: &str| {
        logger.log(LogLevel::Warning, message);
        if args.silence_mode {
            eprintln!("Warning: {message}");
        }
    };
    config_warnings.iter().for_each(|w| warn(w));
    if args.max_plan_age_hours == 0 {
        warn("The plan age limit is off (max-plan-age-hours = 0)");
    }
    if let Some(actual) = &verified.modified_sha256 {
        warn(&format!(
            "Running a MODIFIED plan (--allow-modified-plan): content sha256 is {actual}, the file says {}",
            verified.plan.sha256
        ));
    }
    if args.silence_mode {
        println!(
            "Starting PostgreSQL reindexer (silence mode enabled - logs are being written to {})",
            args.log_file
        );
    }

    let result = apply_verified_plan(&args, verified, logger.clone()).await;
    if let Err(e) = &result {
        logger.log(LogLevel::Error, &format!("apply failed: {e:#}"));
        if e.downcast_ref::<LongTransactionStop>().is_some() {
            // process::exit skips destructors; logging at Error level has flushed the file
            std::process::exit(LONG_TXN_EXIT_CODE);
        }
    }
    result
}

async fn apply_verified_plan(args: &ApplyArgs, verified: VerifiedPlan, logger: Arc<Logger>) -> Result<()> {
    let VerifiedPlan { plan, modified_sha256 } = verified;
    logger.log(
        LogLevel::Info,
        &format!(
            "Plan {} ({} index(es), generated {}, sha256 {})",
            plan.plan_id,
            plan.items.len(),
            plan.generated_at,
            modified_sha256.as_deref().unwrap_or(&plan.sha256)
        ),
    );

    // 2. Connect, and make sure this is the database the plan was made for
    let connection = ConnectionConfig::from_args(
        args.host.clone(),
        args.port,
        args.database.clone(),
        args.username.clone(),
        args.password.clone(),
        args.sslmode,
        args.ssl_ca_cert.clone(),
        args.ssl_client_cert.clone(),
        args.ssl_client_key.clone(),
    )?;
    let client = create_connection_ssl(
        &connection.build_connection_string(),
        &connection.sslmode,
        connection.ssl_ca_cert.clone(),
        connection.ssl_client_cert.clone(),
        connection.ssl_client_key.clone(),
        &logger,
    )
    .await?;
    check_target(&client, &plan).await?;
    logger.log(LogLevel::Success, "The server and database match the plan");

    validation::validate_threads_and_workers(&client, &logger, args.threads, args.max_parallel_maintenance_workers)
        .await?;
    validation::validate_tablespace(&client, &logger, args.tablespace.as_deref()).await?;

    // 3. Compare the plan with the catalog
    let items = if args.resume {
        let items = unfinished_items(&client, &plan).await?;
        logger.log(
            LogLevel::Info,
            &format!("Resume: {} of {} plan item(s) are unfinished", items.len(), plan.items.len()),
        );
        if items.is_empty() {
            logger.log_always(LogLevel::Success, "Nothing left to do for this plan");
            return Ok(());
        }
        items
    } else {
        plan.items.clone()
    };
    if items.is_empty() {
        logger.log_always(LogLevel::Success, "The plan lists no indexes; nothing to do");
        return Ok(());
    }

    let wanted: Vec<(&str, &str)> = items.iter().map(|i| (i.schema.as_str(), i.index.as_str())).collect();
    let report = check_drift(&items, &fetch_catalog_indexes(&client, &wanted).await?);
    for (level, message) in &report.messages {
        logger.log(*level, message);
    }
    logger.log(
        LogLevel::Info,
        &format!(
            "Drift check: {} of {} index(es) match the plan, {} will be skipped",
            report.to_rebuild.len(),
            items.len(),
            report.skip_count
        ),
    );
    if args.on_drift == OnDrift::Abort && report.skip_count > 0 {
        anyhow::bail!(
            "--on-drift abort: {} plan item(s) would be skipped. Nothing was reindexed.",
            report.skip_count
        );
    }

    let orphan_candidates = if args.clean_orphaned_indexes {
        find_orphaned_indexes(&client, &items).await?
    } else {
        Vec::new()
    };
    let execution = execution_settings(args);

    // A dry run ends here, having only read
    if args.dry_run {
        for orphan in &orphan_candidates {
            logger.log(
                LogLevel::Info,
                &format!("A real run would drop the orphaned index {}.{}", orphan.schema_name, orphan.index_name),
            );
        }
        // The same bloat decision the workers would make, so the preview lists what would run
        let to_rebuild = match plan.selection.reindex_only_bloated {
            Some(threshold) => preview_bloat_filter(&client, report.to_rebuild, threshold, &logger)
                .await
                .context("Failed to apply the plan's bloat threshold for the dry run")?,
            None => report.to_rebuild,
        };
        logger.log_dry_run(&to_rebuild, args.concurrently, args.tablespace.as_deref(), args.comment);
        dry_run_long_transaction_report(&client, &execution, &logger).await;
        return Ok(());
    }

    // 4. Run what is left through the same pipeline as a reindex run
    let schemas: Vec<String> = items
        .iter()
        .map(|i| i.schema.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let settings = PipelineSettings {
        execution,
        schemas,
        table: None,
        excluded_indexes: HashSet::new(),
        // Each worker checks again just before the rebuild, as in a reindex run
        bloat_threshold: plan.selection.reindex_only_bloated,
        index_type: IndexFilterType::Btree,
        session_id: Some(state::generate_session_id()),
        plan: Some(PlanPipeline {
            run: Arc::new(PlanRun::new(&plan.plan_id, &items)),
            drifted: report.drifted,
            modified_sha256,
            orphan_candidates,
        }),
    };
    run_pipeline(client, connection, report.to_run, settings, logger).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drift::CatalogIndex;
    use crate::plan_file::tests::{item, plan};
    use clap::{Args as _, FromArgMatches};
    use std::collections::BTreeSet;

    fn parse(argv: &[&str]) -> (ApplyArgs, ArgMatches) {
        let matches = ApplyArgs::augment_args(clap::Command::new("apply"))
            .try_get_matches_from(["apply", "--plan", "p.json"].into_iter().chain(argv.iter().copied()))
            .expect("command line parses");
        (ApplyArgs::from_arg_matches(&matches).expect("args from matches"), matches)
    }

    fn merged(argv: &[&str], toml_text: &str) -> Result<ApplyArgs> {
        let (args, matches) = parse(argv);
        merge_apply_config(toml::from_str(toml_text).expect("config parses"), args, &matches)
    }

    const FILE: &str = "max-plan-age-hours = 24\non-drift = \"abort\"\nthreads = 8\nconcurrently = false\n\
        log-file = \"file.log\"\nsslmode = \"require\"\nlock-timeout-seconds = 30\n";

    #[test]
    fn typed_defaults_beat_the_file() {
        let a = merged(
            &[
                "--max-plan-age-hours", "168", "--on-drift", "skip", "--threads", "2", "--concurrently",
                "--log-file", "reindexer.log", "--sslmode", "disable", "--lock-timeout-seconds", "0",
            ],
            FILE,
        )
        .unwrap();
        assert_eq!((a.max_plan_age_hours, a.on_drift, a.threads), (168, OnDrift::Skip, 2));
        assert_eq!((a.concurrently, a.log_file.as_str()), (true, "reindexer.log"));
        assert_eq!((a.sslmode, a.lock_timeout_seconds), (SslMode::Disable, 0));
    }

    #[test]
    fn file_applies_when_nothing_is_typed() {
        let a = merged(&[], FILE).unwrap();
        assert_eq!((a.max_plan_age_hours, a.on_drift, a.threads), (24, OnDrift::Abort, 8));
        assert_eq!((a.concurrently, a.log_file.as_str()), (false, "file.log"));
        assert_eq!((a.sslmode, a.lock_timeout_seconds), (SslMode::Require, 30));
    }

    #[test]
    fn plan_age_limit_defaults_to_a_week() {
        assert_eq!(merged(&[], "").unwrap().max_plan_age_hours, 168);
    }

    #[test]
    fn invalid_values_in_the_file_are_errors() {
        for text in ["on-drift = \"ignore\"", "long-transaction-action = \"x\"", "sslmode = \"x\""] {
            assert!(merged(&[], text).is_err(), "{text}");
        }
    }

    #[test]
    fn selection_flags_are_refused() {
        for flag in [
            vec!["--schema", "s"], vec!["-s", "s"], vec!["--discover-all-schemas"], vec!["--table", "t"],
            vec!["--index-type", "all"], vec!["--min-size-gb", "1"], vec!["--max-size-gb", "1"],
            vec!["--exclude-indexes", "i"], vec!["--reindex-only-bloated", "10"],
            vec!["--order-by-size", "asc"], vec!["--include-partitions"], vec!["--sort-by", "size"],
        ] {
            let error = ApplyArgs::augment_args(clap::Command::new("apply"))
                .try_get_matches_from(["apply", "--plan", "p"].into_iter().chain(flag.iter().copied()))
                .expect_err("must be refused");
            assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict, "{flag:?}: {error}");
        }
    }

    /// Full struct literal (no `..`): a new field must be listed here, and then be a known key
    #[test]
    fn apply_config_keys_are_all_known() {
        let cfg = ApplyConfig {
            host: Some("h".into()), port: Some(1), database: Some("d".into()), username: Some("u".into()),
            password: Some("p".into()), sslmode: Some("disable".into()), ssl_ca_cert: Some("c".into()),
            ssl_client_cert: Some("c".into()), ssl_client_key: Some("k".into()), dry_run: Some(false),
            threads: Some(1), skip_inactive_replication_slots: Some(false),
            skip_sync_replication_connection: Some(false), skip_active_vacuums: Some(false),
            max_replica_lag_bytes: Some(1), max_replica_lag_wait_secs: Some(1), pacing_ms: Some(1),
            max_transaction_age_seconds: Some(1), long_transaction_action: Some("wait".into()),
            long_transaction_wait_secs: Some(1), maintenance_work_mem_gb: Some(1),
            max_parallel_maintenance_workers: Some(1), maintenance_io_concurrency: Some(1),
            lock_timeout_seconds: Some(1), log_statement: Some("all".into()), log_file: Some("l".into()),
            log_format: Some("text".into()), concurrently: Some(true), clean_orphaned_indexes: Some(false),
            tablespace: Some("t".into()), resume: Some(false), comment: Some(false),
            silence_mode: Some(false), ask_confirmation: Some(false), analyze_tables: Some("t".into()),
            max_plan_age_hours: Some(1), on_drift: Some("skip".into()),
        };
        let fields: BTreeSet<String> =
            toml::Value::try_from(cfg).unwrap().as_table().unwrap().keys().cloned().collect();
        let apply_only: BTreeSet<&str> = fields
            .iter()
            .map(String::as_str)
            .filter(|k| !crate::config::CONFIG_FILE_KEYS.contains(k))
            .collect();
        assert_eq!(apply_only, APPLY_CONFIG_KEYS.iter().copied().collect());
    }

    // --- offline verification -------------------------------------------------

    fn now_for(plan: &PlanFile) -> chrono::DateTime<chrono::Utc> {
        plan.generated_at().unwrap() + chrono::Duration::hours(1)
    }

    fn verify(plan: PlanFile, argv: &[&str]) -> Result<VerifiedPlan> {
        let now = now_for(&plan);
        verify_plan(plan, &parse(argv).0, now)
    }

    fn one_item_plan() -> PlanFile {
        plan(vec![item(1, "s", "t", "i")])
    }

    #[test]
    fn untouched_plan_verifies() {
        assert_eq!(verify(one_item_plan(), &[]).unwrap().modified_sha256, None);
    }

    #[test]
    fn edited_plan_needs_the_override() {
        let mut edited = one_item_plan();
        edited.items[0].index = "other".into();
        let message = verify(edited.clone(), &[]).unwrap_err().to_string();
        assert!(message.contains("Checksum mismatch"), "{message}");
        let verified = verify(edited.clone(), &["--allow-modified-plan"]).unwrap();
        assert_eq!(verified.modified_sha256, Some(edited.content_sha256().unwrap()));
    }

    #[test]
    fn expected_sha256_is_compared_with_the_content_not_the_field() {
        let approved = one_item_plan().sha256;
        assert!(verify(one_item_plan(), &["--expect-sha256", &approved.to_uppercase()]).is_ok());

        // An edit that keeps the approved hash in the file must not pass, even with the override
        let mut edited = one_item_plan();
        edited.items[0].index = "other".into();
        let message = verify(edited, &["--allow-modified-plan", "--expect-sha256", &approved])
            .unwrap_err()
            .to_string();
        assert!(message.contains("--expect-sha256 mismatch"), "{message}");
    }

    #[test]
    fn a_bloat_threshold_needs_the_estimator_it_was_chosen_for() {
        let mut other = one_item_plan();
        other.selection.bloat_method = "pgstatindex_v1".into();
        other.seal().unwrap();
        assert!(other.selection.reindex_only_bloated.is_some());
        let message = verify(other.clone(), &[]).unwrap_err().to_string();
        assert!(message.contains("pgstatindex_v1"), "{message}");

        // Without a threshold nothing is compared, so the method does not matter
        other.selection.reindex_only_bloated = None;
        other.seal().unwrap();
        assert!(verify(other, &[]).is_ok());
    }

    #[test]
    fn expected_plan_id_and_age_are_enforced() {
        let message = verify(one_item_plan(), &["--expect-plan-id", "nope"]).unwrap_err().to_string();
        assert!(message.contains("--expect-plan-id mismatch"), "{message}");
        let id = one_item_plan().plan_id;
        assert!(verify(one_item_plan(), &["--expect-plan-id", &id]).is_ok());

        let old = one_item_plan();
        let now = old.generated_at().unwrap() + chrono::Duration::hours(169);
        assert!(verify_plan(old.clone(), &parse(&[]).0, now).is_err());
        assert!(verify_plan(old.clone(), &parse(&["--max-plan-age-hours", "169"]).0, now).is_ok());
        assert!(verify_plan(old, &parse(&["--max-plan-age-hours", "0"]).0, now).is_ok());
    }

    #[test]
    fn major_versions() {
        assert_eq!(major_version(160014), 16);
        assert_eq!(major_version(130000), 13);
    }

    // --- plan items to the work list ------------------------------------------

    #[test]
    fn conversion_keeps_plan_order_and_awkward_names() {
        let items = vec![
            item(1, "my\"schema", "a table", "idx with space"),
            item(2, "ünï", "таблица", "索引"),
            item(3, "a.b", "t", "c"),
            item(4, "a", "t", "b.c"),
        ];
        let catalog: CatalogMap = items
            .iter()
            .map(|i| {
                let current = CatalogIndex {
                    schema: i.schema.clone(), index: i.index.clone(), table: i.table.clone(),
                    access_method: "btree".into(), relkind: "i".into(), is_primary: false,
                    is_unique: false, is_exclusion: false, is_valid: true, is_ready: true,
                    size_bytes: i.size_bytes, indexdef_md5: i.indexdef_md5.clone(),
                };
                ((i.schema.clone(), i.index.clone()), current)
            })
            .collect();
        let report = check_drift(&items, &catalog);
        let got: Vec<(&str, &str)> = report
            .to_run
            .iter()
            .map(|i| (i.schema_name.as_str(), i.index_name.as_str()))
            .collect();
        let want: Vec<(&str, &str)> = items.iter().map(|i| (i.schema.as_str(), i.index.as_str())).collect();
        assert_eq!(got, want);
        assert_eq!(report.skip_count, 0);
    }

    #[test]
    fn invalid_items_reach_the_workers_but_are_not_rebuilt_and_drift_is_left_out() {
        let items = vec![item(1, "s", "t", "invalid"), item(2, "s", "t", "gone")];
        let catalog: CatalogMap = [(
            ("s".to_string(), "invalid".to_string()),
            CatalogIndex {
                schema: "s".into(), index: "invalid".into(), table: "t".into(),
                access_method: "btree".into(), relkind: "i".into(), is_primary: false,
                is_unique: false, is_exclusion: false, is_valid: false, is_ready: true,
                size_bytes: 1, indexdef_md5: items[0].indexdef_md5.clone(),
            },
        )]
        .into();
        let report = check_drift(&items, &catalog);
        assert_eq!(report.to_run.len(), 1);
        assert!(report.to_rebuild.is_empty());
        assert_eq!(report.drifted, [("s".to_string(), "gone".to_string())]);
        assert_eq!(report.skip_count, 2, "--on-drift abort counts both");
    }
}
