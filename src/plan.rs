use clap::{parser::ValueSource, ArgMatches};
use crate::config::MAX_BLOAT_THRESHOLD_PERCENTAGE;
use crate::index_operations::{bloat_skip_message, parse_name_list};
use crate::connection::{create_connection_ssl, get_system_identifier, ConnectionConfig};
use crate::drift::{fetch_catalog_indexes, ineligibility_reason, CatalogMap};
use crate::plan_file::{
    check_output_free, write_atomic, PlanFile, PlanItem, PlanSelection, PlanSource, BLOAT_METHOD,
    FORMAT_VERSION, PLAN_ACCESS_METHOD,
};
use crate::logging::Logger;
use crate::queries::{GET_PLAN_INDEXES, GET_PLAN_INDEXES_COMPAT};
use crate::schema::{discover_all_user_schemas, schema_exists};
use crate::types::{LogFormat, PlanIndexInfo, PlanOutputFormat, SortBy, SslMode};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::Path;

/// CLI arguments for the `plan` subcommand
#[derive(clap::Args, Debug)]
#[command(about = "Generate a ranked index worklist without modifying the database")]
pub struct PlanArgs {
    #[arg(short = 'H', long, help = "Host to connect to PostgreSQL")]
    pub host: Option<String>,

    #[arg(short, long, help = "Port to connect to PostgreSQL")]
    pub port: Option<u16>,

    #[arg(short, long, help = "Database name to connect to")]
    pub database: Option<String>,

    #[arg(short = 'U', long, help = "Username for the PostgreSQL user")]
    pub username: Option<String>,

    #[arg(short = 'P', long, help = "Password for the PostgreSQL user")]
    pub password: Option<String>,

    #[arg(
        short = 's',
        long,
        help = "Schema name(s) to plan, comma-separated. Not required if --discover-all-schemas is used."
    )]
    pub schema: Option<String>,

    #[arg(
        long,
        default_value = "false",
        help = "Discover all user schemas automatically"
    )]
    pub discover_all_schemas: bool,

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

    #[arg(
        short = 'C',
        long,
        value_name = "FILE",
        help = "Path to TOML configuration file"
    )]
    pub config: Option<String>,

    #[arg(short = 't', long, help = "Only indexes on tables with this name")]
    pub table: Option<String>,

    #[arg(long, help = "Only indexes of at least this size in GB (default: no limit)")]
    pub min_size_gb: Option<u64>,

    #[arg(long, help = "Only indexes smaller than this size in GB (default: no limit)")]
    pub max_size_gb: Option<u64>,

    #[arg(long, help = "Comma-separated list of index names to leave out")]
    pub exclude_indexes: Option<String>,

    #[arg(
        long,
        value_name = "PERCENTAGE",
        help = "Only indexes whose estimated bloat is at or above this percentage (0-100). Indexes whose bloat cannot be estimated are left out and counted on stderr."
    )]
    pub reindex_only_bloated: Option<u8>,

    #[arg(
        long,
        default_value = "bloat",
        help = "Comma-separated ranking criteria: bloat, size, scan-frequency, age"
    )]
    pub sort_by: String,

    #[arg(
        long,
        default_value = "json",
        value_parser = clap::value_parser!(PlanOutputFormat),
        help = "Output format: json, csv, or plan (a plan file for the apply subcommand; plain non-unique B-tree indexes only)"
    )]
    pub format: PlanOutputFormat,

    #[arg(short = 'o', long, help = "Write output to file instead of stdout")]
    pub output: Option<String>,

    #[arg(long, help = "With --format plan: overwrite the output file if it exists")]
    pub force: bool,
}

/// Top-level keys the plan subcommand reads from a TOML file, in addition to `CONFIG_FILE_KEYS`.
/// A unit test below keeps this list in sync with `PlanConfig`.
pub const PLAN_CONFIG_KEYS: &[&str] = &["sort-by", "format", "output"];

/// TOML config subset recognised by the plan subcommand
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
struct PlanConfig {
    host: Option<String>,
    port: Option<u16>,
    database: Option<String>,
    username: Option<String>,
    password: Option<String>,
    schema: Option<String>,
    discover_all_schemas: Option<bool>,
    sslmode: Option<String>,
    ssl_ca_cert: Option<String>,
    ssl_client_cert: Option<String>,
    ssl_client_key: Option<String>,
    table: Option<String>,
    min_size_gb: Option<u64>,
    max_size_gb: Option<u64>,
    exclude_indexes: Option<String>,
    reindex_only_bloated: Option<u8>,
    sort_by: Option<String>,
    format: Option<String>,
    output: Option<String>,
}

fn load_plan_config(path: &str) -> Result<PlanConfig> {
    if !Path::new(path).exists() {
        return Err(anyhow::anyhow!("Configuration file not found: {}", path));
    }
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("Failed to read configuration file: {}", path))?;

    // Warn on stderr so stdout stays clean JSON/CSV. Keys used by the main run are accepted
    // here too, because one config file is often shared between the two commands.
    let known: Vec<&str> = crate::config::CONFIG_FILE_KEYS
        .iter()
        .chain(PLAN_CONFIG_KEYS.iter())
        .chain(crate::config::APPLY_CONFIG_KEYS.iter())
        .copied()
        .collect();
    for unknown in crate::config::find_unknown_config_keys(&content, &known) {
        eprintln!("Warning: {}", crate::config::unknown_key_warning(path, &unknown));
    }
    toml::from_str::<PlanConfig>(&content)
        .with_context(|| format!("Failed to parse TOML configuration file: {}", path))
}

fn merge_plan_config(cfg: PlanConfig, mut args: PlanArgs, matches: &ArgMatches) -> PlanArgs {
    // A value typed on the command line wins over the file, even if it equals the default
    let from_cli = |id: &str| matches.value_source(id) == Some(ValueSource::CommandLine);

    if args.host.is_none() {
        args.host = cfg.host;
    }
    if args.port.is_none() {
        args.port = cfg.port;
    }
    if args.database.is_none() {
        args.database = cfg.database;
    }
    if args.username.is_none() {
        args.username = cfg.username;
    }
    if args.password.is_none() {
        args.password = cfg.password;
    }
    if args.schema.is_none() {
        args.schema = cfg.schema;
    }
    if !from_cli("discover_all_schemas") {
        args.discover_all_schemas = cfg.discover_all_schemas.unwrap_or(false);
    }
    if !from_cli("sslmode") {
        if let Some(ref mode_str) = cfg.sslmode {
            if let Ok(mode) = mode_str.parse::<SslMode>() {
                args.sslmode = mode;
            }
        }
    }
    if args.ssl_ca_cert.is_none() {
        args.ssl_ca_cert = cfg.ssl_ca_cert;
    }
    if args.ssl_client_cert.is_none() {
        args.ssl_client_cert = cfg.ssl_client_cert;
    }
    if args.ssl_client_key.is_none() {
        args.ssl_client_key = cfg.ssl_client_key;
    }
    if !from_cli("sort_by") {
        if let Some(s) = cfg.sort_by {
            args.sort_by = s;
        }
    }
    if !from_cli("format") {
        if let Some(fmt) = cfg.format {
            if let Ok(parsed) = fmt.parse::<PlanOutputFormat>() {
                args.format = parsed;
            }
        }
    }
    if args.output.is_none() {
        args.output = cfg.output;
    }
    // A shared file often sets these for the reindex run. json and csv never applied them, so
    // only a plan file takes them from the file: existing json and csv output stays the same.
    if args.format != PlanOutputFormat::Plan {
        return args;
    }
    if args.table.is_none() {
        args.table = cfg.table;
    }
    if args.min_size_gb.is_none() {
        args.min_size_gb = cfg.min_size_gb;
    }
    if args.max_size_gb.is_none() {
        args.max_size_gb = cfg.max_size_gb;
    }
    if args.exclude_indexes.is_none() {
        args.exclude_indexes = cfg.exclude_indexes;
    }
    if args.reindex_only_bloated.is_none() {
        args.reindex_only_bloated = cfg.reindex_only_bloated;
    }
    args
}

/// Which of the ranked candidates a plan keeps. The default keeps everything.
#[derive(Debug, Default)]
struct SelectionFilter {
    table: Option<String>,
    min_size_gb: Option<u64>,
    max_size_gb: Option<u64>,
    exclude_indexes: Vec<String>,
    reindex_only_bloated: Option<u8>,
}

/// How many indexes the bloat filter left out, by reason
#[derive(Debug, Default, PartialEq, Eq)]
struct BloatFilterCounts {
    below_threshold: usize,
    unknown: usize,
}

impl SelectionFilter {
    fn from_args(args: &PlanArgs) -> Result<Self> {
        if args.reindex_only_bloated.is_some_and(|t| t > MAX_BLOAT_THRESHOLD_PERCENTAGE) {
            anyhow::bail!("--reindex-only-bloated must be between 0 and {MAX_BLOAT_THRESHOLD_PERCENTAGE}");
        }
        if let (Some(min), Some(max)) = (args.min_size_gb, args.max_size_gb)
            && min > max
        {
            anyhow::bail!("Minimum index size ({min} GB) cannot be greater than maximum index size ({max} GB)");
        }
        Ok(Self {
            table: args.table.clone(),
            min_size_gb: args.min_size_gb,
            max_size_gb: args.max_size_gb,
            exclude_indexes: parse_name_list(args.exclude_indexes.as_deref()),
            reindex_only_bloated: args.reindex_only_bloated,
        })
    }

    /// Applies the filters. Sizes work as in a reindex run: at least the minimum, below the
    /// maximum. The bloat filter runs last, so its counts cover only otherwise selected indexes.
    fn apply(&self, rows: Vec<PlanIndexInfo>) -> (Vec<PlanIndexInfo>, BloatFilterCounts) {
        let bytes = |gb: u64| i64::try_from(gb.saturating_mul(1 << 30)).unwrap_or(i64::MAX);
        let mut counts = BloatFilterCounts::default();
        let selected = rows
            .into_iter()
            .filter(|row| self.table.as_ref().is_none_or(|t| *t == row.table_name))
            .filter(|row| self.min_size_gb.is_none_or(|min| row.size_bytes >= bytes(min)))
            .filter(|row| self.max_size_gb.is_none_or(|max| row.size_bytes < bytes(max)))
            .filter(|row| !self.exclude_indexes.contains(&row.index_name))
            .filter(|row| {
                let Some(threshold) = self.reindex_only_bloated else {
                    return true;
                };
                // The same decision, on the same two decimals, as a reindex run
                let bloat = row.estimated_bloat_percent.map(round_percent);
                let skipped = bloat_skip_message(bloat, threshold, "", "", "").is_some();
                if skipped && bloat.is_none() {
                    counts.unknown += 1;
                } else if skipped {
                    counts.below_threshold += 1;
                }
                !skipped
            })
            .collect();
        (selected, counts)
    }
}

fn round_percent(percent: f64) -> f64 {
    (percent * 100.0).round() / 100.0
}

fn parse_sort_criteria(sort_by: &str) -> Result<Vec<SortBy>> {
    sort_by
        .split(',')
        .map(|s| s.trim().parse::<SortBy>().map_err(|e| anyhow::anyhow!(e)))
        .collect()
}

/// First server version whose pg_stat_user_indexes has last_idx_scan
const PG_VERSION_WITH_LAST_IDX_SCAN: i32 = 160000;

async fn query_plan_indexes(
    client: &tokio_postgres::Client,
    schemas: &[String],
) -> Result<Vec<PlanIndexInfo>> {
    let mut all_rows: Vec<PlanIndexInfo> = Vec::new();

    // pg_stat_user_indexes.last_idx_scan exists from PostgreSQL 16
    let version_num: i32 = client
        .query_one(crate::queries::GET_PG_VERSION_NUM, &[])
        .await
        .context("Failed to read the PostgreSQL server version")?
        .get(0);
    let query = if version_num >= PG_VERSION_WITH_LAST_IDX_SCAN {
        GET_PLAN_INDEXES
    } else {
        GET_PLAN_INDEXES_COMPAT
    };

    for schema in schemas {
        let rows = client
            .query(query, &[schema])
            .await
            .with_context(|| format!("Failed to query index plan data for schema '{}'", schema))?;

        for row in rows {
            all_rows.push(PlanIndexInfo {
                rank: 0,
                schema_name: row.get(0),
                table_name: row.get(1),
                index_name: row.get(2),
                index_type: row.get(3),
                size_bytes: row.get(4),
                size_pretty: row.get(5),
                scan_count: row.get(6),
                last_scan: row.get(7),
                estimated_bloat_percent: row.get(9),
                last_idx_scan_epoch_secs: row.get(8),
            });
        }
    }

    Ok(all_rows)
}

fn metric(row: &PlanIndexInfo, criterion: SortBy, now_secs: i64) -> f64 {
    match criterion {
        // Unknown bloat is not evidence of bloat, so it ranks with 0
        SortBy::Bloat => row.estimated_bloat_percent.unwrap_or(0.0),
        SortBy::Size => row.size_bytes as f64,
        // Fewer scans = higher priority; negate so normalization puts it at the top
        SortBy::ScanFrequency => -(row.scan_count as f64),
        // Older last scan = higher priority; None (never scanned) = highest priority
        SortBy::Age => match row.last_idx_scan_epoch_secs {
            None => f64::MAX,
            Some(epoch) => (now_secs - epoch) as f64,
        },
    }
}

fn rank_indexes(rows: Vec<PlanIndexInfo>, criteria: &[SortBy]) -> Vec<PlanIndexInfo> {
    if rows.is_empty() || criteria.is_empty() {
        return rows;
    }

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    let scores: Vec<f64> = if criteria.len() == 1 {
        let c = criteria[0];
        rows.iter().map(|r| metric(r, c, now_secs)).collect()
    } else {
        let mut raw: Vec<Vec<f64>> = criteria
            .iter()
            .map(|&c| rows.iter().map(|r| metric(r, c, now_secs)).collect())
            .collect();

        // Normalize each criterion to [0, 1]; f64::MAX (never-scanned) maps to 1.0
        for values in &mut raw {
            let finite: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
            let min = finite.iter().cloned().fold(f64::MAX, f64::min);
            let max = finite.iter().cloned().fold(f64::MIN, f64::max);
            let range = max - min;
            for v in values.iter_mut() {
                *v = if !v.is_finite() {
                    1.0
                } else if range == 0.0 {
                    0.0
                } else {
                    (*v - min) / range
                };
            }
        }

        (0..rows.len())
            .map(|i| raw.iter().map(|vals| vals[i]).sum())
            .collect()
    };

    let mut pairs: Vec<(f64, PlanIndexInfo)> = scores.into_iter().zip(rows).collect();
    pairs.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));

    pairs
        .into_iter()
        .enumerate()
        .map(|(i, (_, mut row))| {
            row.rank = i + 1;
            row
        })
        .collect()
}

fn csv_quote(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn output_json(ranked: &[PlanIndexInfo], dest: &mut dyn Write) -> Result<()> {
    let json = serde_json::to_string_pretty(ranked).context("Failed to serialize plan to JSON")?;
    writeln!(dest, "{}", json)?;
    Ok(())
}

fn output_csv(ranked: &[PlanIndexInfo], dest: &mut dyn Write) -> Result<()> {
    writeln!(
        dest,
        "rank,schema_name,table_name,index_name,index_type,size_bytes,size_pretty,scan_count,last_scan,estimated_bloat_percent"
    )?;
    for row in ranked {
        let last_scan = row.last_scan.as_deref().map(csv_quote).unwrap_or_default();
        let bloat = row
            .estimated_bloat_percent
            .map(|b| format!("{:.2}", b))
            .unwrap_or_default();
        writeln!(
            dest,
            "{},{},{},{},{},{},{},{},{},{}",
            row.rank,
            csv_quote(&row.schema_name),
            csv_quote(&row.table_name),
            csv_quote(&row.index_name),
            csv_quote(&row.index_type),
            row.size_bytes,
            csv_quote(&row.size_pretty),
            row.scan_count,
            last_scan,
            bloat,
        )?;
    }
    Ok(())
}

/// The candidates a plan file may contain, still unranked
async fn eligible_rows(
    client: &tokio_postgres::Client,
    rows: Vec<PlanIndexInfo>,
) -> Result<(Vec<PlanIndexInfo>, CatalogMap)> {
    let wanted: Vec<(&str, &str)> = rows
        .iter()
        .map(|r| (r.schema_name.as_str(), r.index_name.as_str()))
        .collect();
    let catalog = fetch_catalog_indexes(client, &wanted).await?;
    let eligible = rows
        .into_iter()
        .filter(|row| {
            catalog
                .get(&(row.schema_name.clone(), row.index_name.clone()))
                .is_some_and(|c| ineligibility_reason(c).is_none() && c.is_valid && c.is_ready)
        })
        .collect();
    Ok((eligible, catalog))
}

/// Plan items in ranked order. Every ranked row must be in `catalog`.
fn plan_items(ranked: &[PlanIndexInfo], catalog: &CatalogMap) -> Result<Vec<PlanItem>> {
    ranked
        .iter()
        .zip(1u64..)
        .map(|(row, seq)| {
            let current = catalog
                .get(&(row.schema_name.clone(), row.index_name.clone()))
                .with_context(|| format!("No catalog data for {}.{}", row.schema_name, row.index_name))?;
            Ok(PlanItem {
                seq,
                schema: row.schema_name.clone(),
                table: current.table.clone(),
                index: row.index_name.clone(),
                access_method: current.access_method.clone(),
                size_bytes: current.size_bytes,
                estimated_bloat_percent: row.estimated_bloat_percent.map(round_percent),
                scan_count: row.scan_count,
                indexdef_md5: current.indexdef_md5.clone(),
            })
        })
        .collect()
}

async fn plan_source(client: &tokio_postgres::Client, connection: &ConnectionConfig) -> Result<PlanSource> {
    let row = client
        .query_one("SELECT current_database()::text, current_setting('server_version_num')::int", &[])
        .await
        .context("Failed to read the database name and server version")?;
    Ok(PlanSource {
        database: row.get(0),
        host: connection.host.clone(),
        port: connection.port,
        server_version_num: row.get(1),
        system_identifier: get_system_identifier(client).await?,
    })
}

fn write_plan_file(plan: &PlanFile, output: Option<&str>, force: bool) -> Result<()> {
    let json = plan.to_json()?;
    match output {
        Some(path) => write_atomic(path, &json, force)?,
        None => std::io::stdout().lock().write_all(json.as_bytes())?,
    }
    // On stderr, so that stdout stays a valid plan file
    if plan.items.is_empty() {
        eprintln!("Warning: no index qualifies; the plan is empty");
    }
    eprintln!(
        "Plan {}: {} index(es){}\nsha256: {}",
        plan.plan_id,
        plan.items.len(),
        output.map(|path| format!(" written to {path}")).unwrap_or_default(),
        plan.sha256
    );
    Ok(())
}

/// Entry point for the `plan` subcommand. `flags_before_subcommand` names the options that
/// were typed before `plan`, where they have no effect.
pub async fn run_plan(
    mut args: PlanArgs,
    matches: &ArgMatches,
    flags_before_subcommand: &[String],
) -> Result<()> {
    if let Some(config_path) = args.config.clone() {
        let cfg = load_plan_config(&config_path)?;
        args = merge_plan_config(cfg, args, matches);
    }

    let for_plan_file = args.format == PlanOutputFormat::Plan;
    if for_plan_file {
        // A plan is reviewed and then executed, so an option must never be silently dropped
        if !flags_before_subcommand.is_empty() {
            anyhow::bail!(
                "With --format plan, put options after 'plan'. Not accepted before it: {}",
                flags_before_subcommand.join(", ")
            );
        }
        if let Some(path) = &args.output {
            check_output_free(path, args.force)?;
        }
    }

    if args.schema.is_none() && !args.discover_all_schemas {
        return Err(anyhow::anyhow!(
            "Either --schema or --discover-all-schemas must be provided for the plan subcommand"
        ));
    }

    let criteria = parse_sort_criteria(&args.sort_by)?;
    let filter = SelectionFilter::from_args(&args)?;

    let conn_cfg = ConnectionConfig::from_args(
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
    let conn_str = conn_cfg.build_connection_string();

    // Logger passed to create_connection_ssl; silenced so it doesn't pollute plan output
    let logger = Logger::new("/dev/null".to_string(), true, LogFormat::Text);

    let client = create_connection_ssl(
        &conn_str,
        &conn_cfg.sslmode,
        conn_cfg.ssl_ca_cert.clone(),
        conn_cfg.ssl_client_cert.clone(),
        conn_cfg.ssl_client_key.clone(),
        &logger,
    )
    .await?;

    let schemas: Vec<String> = if let Some(schema_str) = &args.schema {
        schema_str
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    } else {
        discover_all_user_schemas(&client).await?
    };

    if schemas.is_empty() {
        return Err(anyhow::anyhow!("No schemas found to plan"));
    }

    // A mistyped schema name would otherwise produce a plausible, empty plan
    if for_plan_file {
        for schema in &schemas {
            if !schema_exists(&client, schema).await? {
                anyhow::bail!("Schema '{schema}' does not exist in the database");
            }
        }
    }

    let rows = query_plan_indexes(&client, &schemas).await?;
    // Filter before ranking: with several criteria the scores depend on the candidate set
    let (rows, bloat_counts) = filter.apply(rows);
    if let Some(threshold) = filter.reindex_only_bloated {
        eprintln!(
            "Bloat filter (threshold {threshold}%): left out {} below the threshold and {} whose bloat cannot be estimated",
            bloat_counts.below_threshold, bloat_counts.unknown
        );
    }
    if for_plan_file {
        let (rows, catalog) = eligible_rows(&client, rows).await?;
        let items = plan_items(&rank_indexes(rows, &criteria), &catalog)?;
        let mut plan = PlanFile {
            format_version: FORMAT_VERSION,
            plan_id: uuid::Uuid::new_v4().to_string(),
            generated_at: jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
            tool_version: env!("CARGO_PKG_VERSION").to_string(),
            source: plan_source(&client, &conn_cfg).await?,
            selection: PlanSelection {
                schemas,
                table: filter.table,
                access_method: PLAN_ACCESS_METHOD.to_string(),
                min_size_gb: filter.min_size_gb,
                max_size_gb: filter.max_size_gb,
                exclude_indexes: filter.exclude_indexes,
                reindex_only_bloated: filter.reindex_only_bloated,
                sort_by: criteria.iter().map(ToString::to_string).collect(),
                bloat_method: BLOAT_METHOD.to_string(),
            },
            items,
            sha256: String::new(),
        };
        plan.seal()?;
        return write_plan_file(&plan, args.output.as_deref(), args.force);
    }

    let ranked = rank_indexes(rows, &criteria);

    match &args.output {
        Some(path) => {
            let file = std::fs::File::create(path)
                .with_context(|| format!("Failed to create output file: {}", path))?;
            let mut writer = std::io::BufWriter::new(file);
            match args.format {
                PlanOutputFormat::Csv => output_csv(&ranked, &mut writer),
                PlanOutputFormat::Json | PlanOutputFormat::Plan => output_json(&ranked, &mut writer),
            }
        }
        None => {
            let stdout = std::io::stdout();
            let mut locked = stdout.lock();
            match args.format {
                PlanOutputFormat::Csv => output_csv(&ranked, &mut locked),
                PlanOutputFormat::Json | PlanOutputFormat::Plan => output_json(&ranked, &mut locked),
            }
        }
    }
}

#[cfg(test)]
mod plan_config_key_tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn plan_only_keys_match_plan_config_struct() {
        // Full struct literal (no `..`): a new PlanConfig field must be listed here too.
        let cfg = PlanConfig {
            host: Some("h".into()),
            port: Some(5432),
            database: Some("d".into()),
            username: Some("u".into()),
            password: Some("p".into()),
            schema: Some("s".into()),
            discover_all_schemas: Some(false),
            sslmode: Some("disable".into()),
            ssl_ca_cert: Some("c".into()),
            ssl_client_cert: Some("c".into()),
            ssl_client_key: Some("k".into()),
            table: Some("t".into()),
            min_size_gb: Some(0),
            max_size_gb: Some(1),
            exclude_indexes: Some("i".into()),
            reindex_only_bloated: Some(20),
            sort_by: Some("bloat".into()),
            format: Some("json".into()),
            output: Some("o".into()),
        };
        let struct_keys: BTreeSet<String> = toml::Value::try_from(cfg)
            .unwrap()
            .as_table()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        let plan_only: BTreeSet<String> = struct_keys
            .iter()
            .filter(|k| !crate::config::CONFIG_FILE_KEYS.contains(&k.as_str()))
            .cloned()
            .collect();
        let listed: BTreeSet<String> = PLAN_CONFIG_KEYS.iter().map(|k| k.to_string()).collect();
        assert_eq!(listed, plan_only, "PLAN_CONFIG_KEYS must list the PlanConfig keys not in CONFIG_FILE_KEYS");
    }
}

#[cfg(test)]
mod plan_precedence_tests {
    use super::*;
    use clap::{Args as _, FromArgMatches};

    fn merged(argv: &[&str], toml_text: &str) -> PlanArgs {
        let matches = PlanArgs::augment_args(clap::Command::new("plan"))
            .try_get_matches_from(std::iter::once("plan").chain(argv.iter().copied()))
            .expect("command line parses");
        let args = PlanArgs::from_arg_matches(&matches).expect("args from matches");
        merge_plan_config(toml::from_str(toml_text).expect("config parses"), args, &matches)
    }

    const FILE: &str = "sort-by = \"size\"\nformat = \"csv\"\nsslmode = \"require\"\n";

    #[test]
    fn typed_defaults_beat_the_file() {
        let a = merged(&["--sort-by", "bloat", "--format", "json", "--sslmode", "disable"], FILE);
        assert_eq!(a.sort_by, "bloat");
        assert_eq!(a.format, PlanOutputFormat::Json);
        assert_eq!(a.sslmode, SslMode::Disable);
    }

    #[test]
    fn typed_selection_flags_beat_the_file() {
        let file = "format = \"plan\"\ntable = \"f\"\nmin-size-gb = 5\nmax-size-gb = 9\nexclude-indexes = \"f\"\nreindex-only-bloated = 50\n";
        let a = merged(
            &["--table", "t", "--min-size-gb", "0", "--max-size-gb", "1", "--exclude-indexes", "x", "--reindex-only-bloated", "0"],
            file,
        );
        assert_eq!((a.table.as_deref(), a.exclude_indexes.as_deref()), (Some("t"), Some("x")));
        assert_eq!((a.min_size_gb, a.max_size_gb, a.reindex_only_bloated), (Some(0), Some(1), Some(0)));
        let b = merged(&[], file);
        assert_eq!((b.min_size_gb, b.max_size_gb, b.reindex_only_bloated), (Some(5), Some(9), Some(50)));
    }

    #[test]
    fn selection_keys_in_the_file_only_apply_to_a_plan_file() {
        let a = merged(&["--format", "json"], "min-size-gb = 5\nexclude-indexes = \"x\"\ntable = \"t\"\n");
        assert_eq!((a.min_size_gb, a.exclude_indexes, a.table), (None, None, None));
    }

    #[test]
    fn file_applies_when_nothing_is_typed() {
        let a = merged(&[], FILE);
        assert_eq!(a.sort_by, "size");
        assert_eq!(a.format, PlanOutputFormat::Csv);
        assert_eq!(a.sslmode, SslMode::Require);
    }
}

#[cfg(test)]
mod selection_tests {
    use super::*;

    fn row(table: &str, index: &str, size_bytes: i64, bloat: Option<f64>) -> PlanIndexInfo {
        PlanIndexInfo {
            rank: 0,
            schema_name: "s".into(),
            table_name: table.into(),
            index_name: index.into(),
            index_type: "btree".into(),
            size_bytes,
            size_pretty: "x".into(),
            scan_count: 0,
            last_scan: None,
            estimated_bloat_percent: bloat,
            last_idx_scan_epoch_secs: None,
        }
    }

    const GB: i64 = 1 << 30;

    fn rows() -> Vec<PlanIndexInfo> {
        vec![
            row("a", "small", 8192, Some(50.0)),
            row("a", "one_gb", GB, Some(19.994)),
            row("b", "two_gb", 2 * GB, Some(19.995)),
            row("b", "unknown", 3 * GB, None),
        ]
    }

    fn names(filter: SelectionFilter) -> Vec<String> {
        filter.apply(rows()).0.into_iter().map(|r| r.index_name).collect()
    }

    #[test]
    fn no_filter_keeps_everything_in_order() {
        assert_eq!(names(SelectionFilter::default()), ["small", "one_gb", "two_gb", "unknown"]);
    }

    #[test]
    fn size_range_includes_the_minimum_and_excludes_the_maximum() {
        let filter = SelectionFilter { min_size_gb: Some(1), max_size_gb: Some(2), ..Default::default() };
        assert_eq!(names(filter), ["one_gb"]);
        let huge = SelectionFilter { max_size_gb: Some(u64::MAX), ..Default::default() };
        assert_eq!(names(huge).len(), 4, "no overflow");
    }

    #[test]
    fn table_and_exclusions() {
        let filter = SelectionFilter {
            table: Some("b".into()),
            exclude_indexes: vec!["two_gb".into()],
            ..Default::default()
        };
        assert_eq!(names(filter), ["unknown"]);
    }

    #[test]
    fn bloat_filter_rounds_like_a_reindex_run_and_leaves_unknown_out() {
        let filter = SelectionFilter { reindex_only_bloated: Some(20), ..Default::default() };
        let (kept, counts) = filter.apply(rows());
        let kept: Vec<_> = kept.iter().map(|r| r.index_name.as_str()).collect();
        assert_eq!(kept, ["small", "two_gb"], "19.995 rounds to 20.00, 19.994 does not");
        assert_eq!(counts, BloatFilterCounts { below_threshold: 1, unknown: 1 });

        let zero = SelectionFilter { reindex_only_bloated: Some(0), ..Default::default() };
        assert_eq!(zero.apply(rows()).1.unknown, 1, "unknown is not 0 percent");
    }

    /// The default `json` and `csv` output, byte for byte
    #[test]
    fn json_and_csv_output_are_unchanged() {
        let mut ranked = vec![row("a", "x,y", 8192, Some(38.456)), row("b", "plain", 16384, None)];
        ranked[0].rank = 1;
        ranked[1].rank = 2;
        ranked[1].last_scan = Some("2026-11-29T09:00:00Z".into());
        ranked[1].last_idx_scan_epoch_secs = Some(1);

        let mut json = Vec::new();
        output_json(&ranked, &mut json).unwrap();
        assert_eq!(String::from_utf8(json).unwrap(), include_str!("../tests/golden/plan.json"));
        let mut csv = Vec::new();
        output_csv(&ranked, &mut csv).unwrap();
        assert_eq!(String::from_utf8(csv).unwrap(), include_str!("../tests/golden/plan.csv"));
    }
}
