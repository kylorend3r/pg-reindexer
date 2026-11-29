use crate::types::ReindexingCheckResults;
use anyhow::{Context, Result};
use tokio_postgres::Client;

// check the active vacuums
pub async fn get_active_vacuum(client: &Client) -> Result<bool> {
    let rows = client
        .query(crate::queries::GET_ACTIVE_VACUUM, &[])
        .await
        .context("Failed to query active vacuums")?;
    Ok(!rows.is_empty())
}

// check the inactive replication slots
pub async fn get_inactive_replication_slots(client: &Client) -> Result<bool> {
    let rows = client
        .query(crate::queries::GET_INACTIVE_REPLICATION_SLOT_COUNT, &[])
        .await
        .context("Failed to query inactive replication slots")?;
    let inactive_replication_slot_count: i64 = rows.first().unwrap().get(0);
    Ok(inactive_replication_slot_count > 0)
}

// check the sync replication connection
pub async fn get_sync_replication_connection(client: &Client) -> Result<bool> {
    let rows = client
        .query(crate::queries::GET_SYNC_REPLICATION_CONNECTION_COUNT, &[])
        .await
        .context("Failed to query sync replication connection")?;
    let sync_replication_connection_count: i64 = rows.first().unwrap().get(0);
    Ok(sync_replication_connection_count > 0)
}

/// Returns the maximum replica lag in bytes across all standbys, or 0 if no replicas exist.
pub async fn get_max_replica_lag_bytes(client: &Client) -> Result<i64> {
    let rows = client
        .query(crate::queries::GET_MAX_REPLICA_LAG_BYTES, &[])
        .await
        .context("Failed to query replica lag from pg_stat_replication")?;
    Ok(rows.first().map(|r| r.get::<_, i64>(0)).unwrap_or(0))
}

// Perform all reindexing checks once and return results
pub async fn perform_reindexing_checks(client: &Client) -> Result<ReindexingCheckResults> {
    let active_vacuum = get_active_vacuum(client).await?;
    let inactive_replication_slots = get_inactive_replication_slots(client).await?;
    let sync_replication_connection = get_sync_replication_connection(client).await?;

    Ok(ReindexingCheckResults {
        active_vacuum,
        inactive_replication_slots,
        sync_replication_connection,
    })
}

// ---------------------------------------------------------------------------
// Long-running transactions
// ---------------------------------------------------------------------------

use crate::types::LongTransactionAction;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// How long a fetched long-transaction report is reused by the workers (seconds)
pub const LONG_TXN_CACHE_TTL: Duration = Duration::from_secs(5);
/// Minimum gap between repeated warnings for the same condition (seconds)
pub const LONG_TXN_WARN_INTERVAL: Duration = Duration::from_secs(60);
/// How many offenders are listed in one log message before "... and N more"
pub const LONG_TXN_LIST_LIMIT: usize = 10;

/// Set when a long-transaction check made the run stop early (abort, or wait gave up).
/// The run then exits with code 3 so schedulers can tell it apart from success.
pub static LONG_TXN_STOP_REQUESTED: AtomicBool = AtomicBool::new(false);

/// Error returned when the long-transaction check stopped the run
#[derive(Debug)]
pub struct LongTransactionStop(pub String);

impl std::fmt::Display for LongTransactionStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LongTransactionStop {}

/// Exit code used when a long-transaction check stopped the run
pub const LONG_TXN_EXIT_CODE: i32 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LongTxnKind {
    Session {
        pid: i32,
        usename: String,
        application_name: String,
        client_addr: String,
        state: String,
    },
    Prepared {
        gid: String,
        owner: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LongTransaction {
    pub kind: LongTxnKind,
    pub age_secs: i64,
}

/// Result of one check. `sessions_observable` is false when the role cannot see other users'
/// sessions; in that case "no offenders" must not be read as "no long transactions".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LongTxnReport {
    pub sessions_observable: bool,
    pub offenders: Vec<LongTransaction>,
}

impl LongTxnReport {
    pub fn clean() -> Self {
        Self { sessions_observable: true, offenders: Vec::new() }
    }
}

/// Finds transactions in the current database older than `min_age_secs` (sessions and prepared
/// transactions). `min_age_secs == 0` disables the check and runs no query.
pub async fn get_long_running_transactions(client: &Client, min_age_secs: u64) -> Result<LongTxnReport> {
    if min_age_secs == 0 {
        return Ok(LongTxnReport::clean());
    }
    let age = min_age_secs as i64;

    let observable: bool = client
        .query_one(crate::queries::CHECK_CAN_SEE_ALL_ACTIVITY, &[])
        .await
        .context("Failed to check pg_stat_activity visibility")?
        .get(0);

    let mut offenders = Vec::new();
    for row in client
        .query(crate::queries::GET_LONG_RUNNING_SESSIONS, &[&age])
        .await
        .context("Failed to query long-running sessions")?
    {
        offenders.push(LongTransaction {
            kind: LongTxnKind::Session {
                pid: row.get(0),
                usename: row.get::<_, Option<String>>(1).unwrap_or_default(),
                application_name: row.get::<_, Option<String>>(2).unwrap_or_default(),
                client_addr: row.get(3),
                state: row.get(4),
            },
            age_secs: row.get(5),
        });
    }
    for row in client
        .query(crate::queries::GET_LONG_PREPARED_TRANSACTIONS, &[&age])
        .await
        .context("Failed to query long-running prepared transactions")?
    {
        offenders.push(LongTransaction {
            kind: LongTxnKind::Prepared {
                gid: row.get(0),
                owner: row.get::<_, Option<String>>(1).unwrap_or_default(),
            },
            age_secs: row.get(2),
        });
    }
    offenders.sort_by(|a, b| b.age_secs.cmp(&a.age_secs));

    Ok(LongTxnReport { sessions_observable: observable, offenders })
}

/// One log line per offender. Never includes query text.
pub fn describe_long_transaction(t: &LongTransaction) -> String {
    match &t.kind {
        LongTxnKind::Session { pid, usename, application_name, client_addr, state } => format!(
            "session pid={} user={} application={} client={} state={} age={}s",
            pid,
            usename,
            if application_name.is_empty() { "-" } else { application_name },
            if client_addr.is_empty() { "-" } else { client_addr },
            if state.is_empty() { "-" } else { state },
            t.age_secs
        ),
        LongTxnKind::Prepared { gid, owner } => format!(
            "prepared transaction gid={} owner={} age={}s",
            gid, owner, t.age_secs
        ),
    }
}

/// Log lines for a report: the unobservable warning first (if any), then up to `limit` offenders.
pub fn describe_report(report: &LongTxnReport, limit: usize) -> Vec<String> {
    let mut lines = Vec::new();
    if !report.sessions_observable {
        lines.push(
            "sessions of other roles are not visible to this role: long-running transactions cannot be ruled out \
             (grant pg_read_all_stats or pg_monitor)"
                .to_string(),
        );
    }
    lines.extend(report.offenders.iter().take(limit).map(describe_long_transaction));
    if report.offenders.len() > limit {
        lines.push(format!("... and {} more", report.offenders.len() - limit));
    }
    lines
}

/// What the caller should do after looking at a report
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LongTxnDecision {
    /// Nothing to do
    Proceed,
    /// Log these lines (once per interval) and carry on
    Warn(Vec<String>),
    /// Keep waiting; the wait limit has not been reached
    Wait,
    /// Stop: the wait limit was reached, or the action is abort
    Stop(Vec<String>),
}

/// Pure decision: no database access. `waited_secs` is the continuous time already spent waiting.
pub fn decide_long_txn(
    action: LongTransactionAction,
    report: &LongTxnReport,
    waited_secs: u64,
    wait_limit_secs: u64,
) -> LongTxnDecision {
    if report.offenders.is_empty() {
        if report.sessions_observable {
            return LongTxnDecision::Proceed;
        }
        return LongTxnDecision::Warn(describe_report(report, 0));
    }
    let lines = describe_report(report, LONG_TXN_LIST_LIMIT);
    match action {
        LongTransactionAction::Warn => LongTxnDecision::Warn(lines),
        LongTransactionAction::Wait if waited_secs >= wait_limit_secs => LongTxnDecision::Stop(lines),
        LongTransactionAction::Wait => LongTxnDecision::Wait,
        LongTransactionAction::Abort => LongTxnDecision::Stop(lines),
    }
}

/// Shared cache for the long-transaction report, so N workers do not each query for every index,
/// plus the timestamp of the last warning (so a warning is logged once per interval, not per index).
#[derive(Debug, Default)]
pub struct LongTxnCache {
    report: tokio::sync::Mutex<Option<(Instant, LongTxnReport)>>,
    last_warning: std::sync::Mutex<Option<Instant>>,
}

impl LongTxnCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the cached report if it is younger than `ttl`, otherwise runs `fetch` and caches it.
    pub async fn get_or_fetch<F, Fut>(&self, ttl: Duration, fetch: F) -> Result<LongTxnReport>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<LongTxnReport>>,
    {
        let mut guard = self.report.lock().await;
        if let Some((at, report)) = guard.as_ref() {
            if at.elapsed() < ttl {
                return Ok(report.clone());
            }
        }
        let fresh = fetch().await?;
        *guard = Some((Instant::now(), fresh.clone()));
        Ok(fresh)
    }

    /// True if no warning was logged within `interval`; records this warning when true.
    pub fn warning_due(&self, interval: Duration) -> bool {
        let mut last = self.last_warning.lock().unwrap_or_else(|p| p.into_inner());
        match *last {
            Some(at) if at.elapsed() < interval => false,
            _ => {
                *last = Some(Instant::now());
                true
            }
        }
    }
}

/// Marks that the long-transaction check stopped the run
pub fn request_long_txn_stop() {
    LONG_TXN_STOP_REQUESTED.store(true, Ordering::SeqCst);
}

pub fn long_txn_stop_requested() -> bool {
    LONG_TXN_STOP_REQUESTED.load(Ordering::SeqCst)
}

#[cfg(test)]
mod long_txn_tests {
    use super::*;

    fn session(pid: i32, age: i64) -> LongTransaction {
        LongTransaction {
            kind: LongTxnKind::Session {
                pid,
                usename: "app".into(),
                application_name: "psql".into(),
                client_addr: "10.0.0.5".into(),
                state: "idle in transaction".into(),
            },
            age_secs: age,
        }
    }

    fn prepared(gid: &str, age: i64) -> LongTransaction {
        LongTransaction {
            kind: LongTxnKind::Prepared { gid: gid.into(), owner: "dba".into() },
            age_secs: age,
        }
    }

    fn report(offenders: Vec<LongTransaction>) -> LongTxnReport {
        LongTxnReport { sessions_observable: true, offenders }
    }

    #[test]
    fn no_offenders_proceeds() {
        for action in [LongTransactionAction::Warn, LongTransactionAction::Wait, LongTransactionAction::Abort] {
            assert_eq!(decide_long_txn(action, &report(vec![]), 0, 60), LongTxnDecision::Proceed);
        }
    }

    #[test]
    fn warn_action_warns_and_never_stops() {
        let r = report(vec![session(1, 4000)]);
        assert!(matches!(decide_long_txn(LongTransactionAction::Warn, &r, 9999, 60), LongTxnDecision::Warn(_)));
    }

    #[test]
    fn wait_below_limit_waits_and_at_limit_stops() {
        let r = report(vec![session(1, 4000)]);
        assert_eq!(decide_long_txn(LongTransactionAction::Wait, &r, 59, 60), LongTxnDecision::Wait);
        assert!(matches!(decide_long_txn(LongTransactionAction::Wait, &r, 60, 60), LongTxnDecision::Stop(_)));
        assert!(matches!(decide_long_txn(LongTransactionAction::Wait, &r, 61, 60), LongTxnDecision::Stop(_)));
    }

    #[test]
    fn abort_stops_immediately() {
        let r = report(vec![session(1, 4000)]);
        assert!(matches!(decide_long_txn(LongTransactionAction::Abort, &r, 0, 60), LongTxnDecision::Stop(_)));
    }

    #[test]
    fn unobservable_without_offenders_warns_and_is_never_clean() {
        let r = LongTxnReport { sessions_observable: false, offenders: vec![] };
        match decide_long_txn(LongTransactionAction::Wait, &r, 0, 60) {
            LongTxnDecision::Warn(lines) => assert!(lines[0].contains("not visible")),
            other => panic!("expected Warn, got {other:?}"),
        }
    }

    #[test]
    fn prepared_only_is_handled_like_sessions() {
        let r = report(vec![prepared("g1", 4000)]);
        assert_eq!(decide_long_txn(LongTransactionAction::Wait, &r, 0, 60), LongTxnDecision::Wait);
        assert!(matches!(decide_long_txn(LongTransactionAction::Abort, &r, 0, 60), LongTxnDecision::Stop(_)));
    }

    #[test]
    fn wait_clock_is_caller_owned_so_it_can_restart() {
        // The decision only sees waited_secs; a caller that resets it when offenders vanish
        // gets Wait again rather than Stop.
        let r = report(vec![session(1, 4000)]);
        assert_eq!(decide_long_txn(LongTransactionAction::Wait, &r, 0, 60), LongTxnDecision::Wait);
    }

    #[test]
    fn log_lines_show_identity_and_age_but_no_query_text() {
        let line = describe_long_transaction(&session(42, 3600));
        assert!(line.contains("pid=42") && line.contains("user=app") && line.contains("application=psql"));
        assert!(line.contains("client=10.0.0.5") && line.contains("age=3600s"));
        assert!(!line.to_lowercase().contains("select"));

        let p = describe_long_transaction(&prepared("my_gid", 900));
        assert!(p.contains("gid=my_gid") && p.contains("owner=dba") && p.contains("age=900s"));
    }

    #[test]
    fn long_lists_are_truncated_with_count() {
        let r = report((1..=12).map(|i| session(i, 4000)).collect());
        let lines = describe_report(&r, LONG_TXN_LIST_LIMIT);
        assert_eq!(lines.len(), LONG_TXN_LIST_LIMIT + 1);
        assert_eq!(lines.last().unwrap(), "... and 2 more");
    }

    #[tokio::test]
    async fn cache_reuses_report_within_ttl_and_refetches_after() {
        use std::sync::atomic::AtomicUsize;
        let cache = LongTxnCache::new();
        let calls = AtomicUsize::new(0);
        let fetch = || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(LongTxnReport::clean())
        };
        cache.get_or_fetch(Duration::from_millis(200), fetch).await.unwrap();
        cache.get_or_fetch(Duration::from_millis(200), fetch).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1, "second call within TTL must not fetch");

        tokio::time::sleep(Duration::from_millis(250)).await;
        cache.get_or_fetch(Duration::from_millis(200), fetch).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2, "call after TTL must fetch again");
    }

    #[test]
    fn warning_is_rate_limited() {
        let cache = LongTxnCache::new();
        assert!(cache.warning_due(Duration::from_secs(60)));
        assert!(!cache.warning_due(Duration::from_secs(60)), "second warning within interval is suppressed");
    }
}
