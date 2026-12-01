/// Application-wide configuration constants and settings

// Connection defaults
pub const DEFAULT_POSTGRES_HOST: &str = "localhost";
pub const DEFAULT_POSTGRES_PORT: u16 = 5432;
pub const DEFAULT_POSTGRES_DATABASE: &str = "postgres";
pub const DEFAULT_POSTGRES_USERNAME: &str = "postgres";

// Thread and worker limits
pub const MAX_THREAD_COUNT: usize = 32;
pub const DEFAULT_POSTGRES_MAINTENANCE_WORKERS: u64 = 2;

// Maintenance work memory limits
pub const MAX_MAINTENANCE_WORK_MEM_GB: u64 = 32;

// Parallel maintenance workers
pub const PARALLEL_WORKERS_SAFETY_DIVISOR: u64 = 2; // max_parallel_maintenance_workers must be < max_parallel_workers / 2

// Maintenance IO concurrency
pub const MAX_MAINTENANCE_IO_CONCURRENCY: u64 = 512;

// Timeouts and delays
pub const MILLISECONDS_PER_SECOND: u64 = 1000;
pub const DEFAULT_DEADLOCK_TIMEOUT: &str = "1s";
pub const DEFAULT_RETRY_DELAY_MS: u64 = 100;

// Retry configuration for transient errors
pub const MAX_REINDEX_RETRIES: u32 = 3; // Maximum number of retry attempts (4 total: 1 initial + 3 retries)
pub const REINDEX_RETRY_DELAY_SECS: u64 = 10; // Delay in seconds between retry attempts

// Bloat threshold limits
pub const MIN_BLOAT_THRESHOLD_PERCENTAGE: u8 = 0;
pub const MAX_BLOAT_THRESHOLD_PERCENTAGE: u8 = 100;


/// Calculate the effective number of maintenance workers
/// Returns the default PostgreSQL value (2) if max_parallel_maintenance_workers is 0
pub fn effective_maintenance_workers(max_parallel_maintenance_workers: u64) -> u64 {
    if max_parallel_maintenance_workers == 0 {
        DEFAULT_POSTGRES_MAINTENANCE_WORKERS
    } else {
        max_parallel_maintenance_workers
    }
}

/// Every top-level key the main run reads from a TOML configuration file, as written in the file.
/// A unit test in `main.rs` keeps this list in sync with the `Config` struct.
pub const CONFIG_FILE_KEYS: &[&str] = &[
    "host",
    "port",
    "database",
    "username",
    "password",
    "schema",
    "discover-all-schemas",
    "table",
    "dry-run",
    "threads",
    "skip-inactive-replication-slots",
    "skip-sync-replication-connection",
    "skip-active-vacuums",
    "max-size-gb",
    "min-size-gb",
    "index-type",
    "maintenance-work-mem-gb",
    "max-parallel-maintenance-workers",
    "maintenance-io-concurrency",
    "lock-timeout-seconds",
    "log-file",
    "log-format",
    "reindex-only-bloated",
    "concurrently",
    "clean-orphaned-indexes",
    "sslmode",
    "ssl-ca-cert",
    "ssl-client-cert",
    "ssl-client-key",
    "exclude-indexes",
    "resume",
    "comment",
    "silence-mode",
    "order-by-size",
    "ask-confirmation",
    "include-partitions",
    "analyze-tables",
    "max-replica-lag-bytes",
    "max-replica-lag-wait-secs",
    "pacing-ms",
    "log-statement",
    "tablespace",
    "max-transaction-age-seconds",
    "long-transaction-action",
    "long-transaction-wait-secs",
];

/// Top-level keys only `apply` reads. A unit test in `apply.rs` keeps this list in sync with
/// `ApplyConfig`.
pub const APPLY_CONFIG_KEYS: &[&str] = &["max-plan-age-hours", "on-drift"];

/// A top-level key in a configuration file that no known setting uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownConfigKey {
    pub key: String,
    /// The known key the user probably meant, when one is close enough.
    pub suggestion: Option<String>,
}

/// Finds top-level keys in `content` (TOML) that are not in `known`.
/// Content that is not valid TOML yields no keys; the caller's own parse reports that error.
pub fn find_unknown_config_keys(content: &str, known: &[&str]) -> Vec<UnknownConfigKey> {
    let Ok(table) = toml::from_str::<toml::Table>(content) else {
        return Vec::new();
    };
    table
        .keys()
        .filter(|key| !known.contains(&key.as_str()))
        .map(|key| UnknownConfigKey {
            key: key.clone(),
            suggestion: suggest_known_key(key, known),
        })
        .collect()
}

/// Suggests a known key: a known key that starts with the unknown one (`ssl` -> `sslmode`),
/// or the nearest known key within two edits (`dry_run` -> `dry-run`).
fn suggest_known_key(key: &str, known: &[&str]) -> Option<String> {
    if let Some(prefix_match) = known.iter().find(|k| k.starts_with(key) && !key.is_empty()) {
        return Some(prefix_match.to_string());
    }
    known
        .iter()
        .map(|k| (edit_distance(key, k), *k))
        .filter(|(d, _)| *d <= 2)
        .min_by_key(|(d, _)| *d)
        .map(|(_, k)| k.to_string())
}

/// Levenshtein distance between two strings, counted in characters.
fn edit_distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut curr = vec![i + 1; b.len() + 1];
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != *cb);
            curr[j + 1] = (prev[j] + cost).min(prev[j + 1] + 1).min(curr[j] + 1);
        }
        prev = curr;
    }
    prev[b.len()]
}

/// Human-readable warning for one unknown key in the file at `path`.
pub fn unknown_key_warning(path: &str, unknown: &UnknownConfigKey) -> String {
    match &unknown.suggestion {
        Some(s) => format!(
            "Unknown key '{}' in configuration file '{}' is ignored. Did you mean '{}'?",
            unknown.key, path, s
        ),
        None => format!(
            "Unknown key '{}' in configuration file '{}' is ignored.",
            unknown.key, path
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edit_distance_basics() {
        assert_eq!(edit_distance("", ""), 0);
        assert_eq!(edit_distance("abc", "abc"), 0);
        assert_eq!(edit_distance("dry_run", "dry-run"), 1);
        assert_eq!(edit_distance("kitten", "sitting"), 3);
    }

    #[test]
    fn suggests_prefix_and_near_keys() {
        assert_eq!(suggest_known_key("ssl", CONFIG_FILE_KEYS).as_deref(), Some("sslmode"));
        assert_eq!(suggest_known_key("dry_run", CONFIG_FILE_KEYS).as_deref(), Some("dry-run"));
        assert_eq!(suggest_known_key("threds", CONFIG_FILE_KEYS).as_deref(), Some("threads"));
        assert_eq!(suggest_known_key("zzzzzzzz", CONFIG_FILE_KEYS), None);
    }

    #[test]
    fn finds_only_unknown_top_level_keys() {
        let content = "host = \"h\"\nssl = true\ndry_run = false\nthreads = 2\n";
        let mut found = find_unknown_config_keys(content, CONFIG_FILE_KEYS);
        found.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].key, "dry_run");
        assert_eq!(found[0].suggestion.as_deref(), Some("dry-run"));
        assert_eq!(found[1].key, "ssl");
        assert_eq!(found[1].suggestion.as_deref(), Some("sslmode"));
    }

    #[test]
    fn invalid_toml_yields_no_warnings() {
        assert!(find_unknown_config_keys("not = [valid", CONFIG_FILE_KEYS).is_empty());
    }
}

/// Default for `--max-transaction-age-seconds`: transactions open longer than this are long-running
pub const DEFAULT_MAX_TRANSACTION_AGE_SECS: u64 = 1800;
/// Default for `--long-transaction-wait-secs`: how long `wait` keeps waiting before giving up
pub const DEFAULT_LONG_TRANSACTION_WAIT_SECS: u64 = 60;
