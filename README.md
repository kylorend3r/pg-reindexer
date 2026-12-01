[![Pg-Reindexer CI](https://github.com/kylorend3r/pg-reindexer/actions/workflows/rust.yml/badge.svg)](https://github.com/kylorend3r/pg-reindexer/actions/workflows/rust.yml)
[![Release](https://github.com/kylorend3r/pg-reindexer/actions/workflows/release.yml/badge.svg)](https://github.com/kylorend3r/pg-reindexer/actions/workflows/release.yml)
[![Security Audit](https://github.com/kylorend3r/pg-reindexer/actions/workflows/security.yml/badge.svg)](https://github.com/kylorend3r/pg-reindexer/actions/workflows/security.yml)

# PostgreSQL Reindexer

A high-performance, production-ready PostgreSQL index maintenance tool written in Rust. Safely reindex your PostgreSQL indexes with intelligent resource management and comprehensive logging.

![Reindexer](assets/reindex.gif)

## Why pg-reindexer?

- **No extensions, no dependencies** — works with PostgreSQL 12 and newer (see [Requirements](#requirements)); no `pg_repack`, `pgstattuple`, or any other extension required
- **Zero-dependency binary** — single static binary; no runtime, no package manager, no install scripts
- **Zero-downtime reindexing** — uses `REINDEX INDEX CONCURRENTLY` by default so production traffic is unaffected
- **Safe by default** — pre-flight safety checks (active vacuums, inactive replication slots, sync replication) block operations that could cause issues
- **Resumable sessions** — interrupted runs are never wasted; `--resume` picks up exactly where it left off
- **Fine-grained control** — bloat filtering, size limits, per-index exclusions, configurable parallelism, and maintenance memory settings
- **Replica lag awareness** — adaptive throttling pauses index acquisition when replication lag exceeds a configured threshold, protecting standbys automatically
- **Pre-flight planning** — `plan` subcommand produces a ranked, read-only index worklist (JSON or CSV) so you can review what will be reindexed before touching the database
- **Plan, review, apply** — `plan --format plan` writes a checksummed worklist and `apply` runs exactly that list, after checking that the database still matches it
- **Production-ready observability** — every operation logged to `reindexer.reindex_logbook` with before/after sizes and duration

## Who Is This For?

pg-reindexer is built for **DBAs, SREs, and backend engineers** who manage PostgreSQL in production and need a safe, automated way to keep indexes healthy — without downtime, without extensions, and without complex setup.

It's a particularly good fit if you are:

- **Running PostgreSQL on a managed cloud service** (AWS RDS, Aurora, Google Cloud SQL, Supabase, Neon, etc.) where `pg_repack` and other extension-based tools are unavailable or require elevated privileges you don't have. pg-reindexer uses only standard SQL and works out of the box on any managed Postgres.

- **Running PostgreSQL on-premises** and want a maintenance tool you can drop onto any server as a single binary — no runtime, no package manager, no install scripts. Copy it, run it, done. Full `.pgpass`, SSL/TLS, and custom CA certificate support covers the typical on-prem setup.

- **A small team without a dedicated DBA** who needs safe, automated index maintenance but doesn't have the expertise to write and maintain custom reindexing scripts. The pre-flight safety checks, retry logic, and replication awareness handle the hard parts for you.

- **An infrastructure or platform engineer** who wants to run index maintenance as a scheduled job or CI/CD pipeline step. The `--silence-mode`, `--dry-run`, JSON log output, and single-binary distribution make it straightforward to integrate into any automation stack.

- **Anyone hitting index bloat** on large tables where `REINDEX` without `CONCURRENTLY` would lock the table and take down your application. pg-reindexer defaults to `REINDEX INDEX CONCURRENTLY` so production traffic is never blocked.

## Table of Contents

- [Who Is This For?](#who-is-this-for)
- [Why pg-reindexer?](#why-pg-reindexer)
- [Quick Start](#quick-start)
- [Usage Examples](#usage-examples)
- [Plan Subcommand](#plan-subcommand)
- [Plan and Apply](#plan-and-apply)
- [Configuration File](#configuration-file)
- [Environment Variables](#environment-variables)
- [Command Line Interface](#command-line-interface)
- [Key Features](#key-features)
- [Database Schema](#database-schema)
- [License](#license)
- [Support](#support)

## Quick Start

### Installation

```bash
# Build from source
git clone https://github.com/kylorend3r/pg-reindexer
cd pg-reindexer
cargo build --release
```

Or download a prebuilt binary from the [Releases page](https://github.com/kylorend3r/pg-reindexer/releases). Each release provides a `pg-reindexer-<platform>-<tag>.tar.gz` archive for:

| Platform | Archive name part |
|---|---|
| Linux x86_64 (static, musl) | `linux-musl` |
| Linux arm64 (static, musl) | `linux-arm64-musl` |
| macOS x86_64 | `macos-x86_64` |
| macOS arm64 | `macos-arm64` |

### Requirements

- **PostgreSQL 12+** for the default mode (`REINDEX INDEX CONCURRENTLY`). Use `--concurrently false` for plain `REINDEX`.
- **PostgreSQL 16+** for full `plan` output (the last-scan column). On 15 and older, `plan` uses a compatible query and reports `last_scan` as null, so the `age` criterion cannot tell indexes apart.
- **PostgreSQL 14+** for `--tablespace` and for `ANALYZE (SKIP_LOCKED)` in `--analyze-tables`. Older versions fall back to plain `ANALYZE`.

## Usage Examples

```bash
# Dry run — always test first
pg-reindexer --database mydb --schema public --dry-run

# Reindex all indexes across multiple schemas with 4 threads
pg-reindexer --database mydb --schema public,app_schema --threads 4

# Maintenance window with high-performance settings
pg-reindexer --database mydb --schema public --threads 8 --maintenance-work-mem-gb 4 --max-parallel-maintenance-workers 4

# SSL connection to remote server with bloat-based filtering
pg-reindexer --database mydb --schema public --host prod-db.company.com --sslmode require --reindex-only-bloated 15

# Resume an interrupted session in silence mode
pg-reindexer --database mydb --schema public --resume --silence-mode

# Run post-reindex ANALYZE on selected tables (PG14+ uses SKIP_LOCKED; older versions fall back automatically)
pg-reindexer --database mydb --schema public --analyze-tables public.users,orders

# Preview ranked index worklist before reindexing (no DB writes)
pg-reindexer plan --database mydb --schema public --sort-by bloat,size --format json
```

## Plan Subcommand

The `plan` subcommand connects to PostgreSQL, queries index metadata, and outputs a ranked worklist — **without writing anything to the database**. Use it to review which indexes will be reindexed and in what order before running the actual operation.

```bash
# JSON output ranked by bloat (default)
pg-reindexer plan --database mydb --schema public

# Multi-criteria ranking: bloat first, then size as tiebreaker
pg-reindexer plan --database mydb --schema public --sort-by bloat,size

# CSV output to file
pg-reindexer plan --database mydb --schema public --sort-by size --format csv --output /tmp/plan.csv

# Discover all schemas
pg-reindexer plan --database mydb --discover-all-schemas --sort-by age
```

### Sort Criteria

| Criterion | Description |
|-----------|-------------|
| `bloat` | Estimated bloat percentage (highest bloat ranked first) |
| `size` | Physical index size in bytes (largest first) |
| `scan-frequency` | Indexes scanned least frequently ranked first |
| `age` | Indexes not scanned for the longest time ranked first; never-scanned indexes rank highest |

Multiple criteria can be combined with a comma (`--sort-by bloat,size`). Each criterion is normalized to `[0, 1]` and the scores are summed to produce the final rank.

### Plan Output Shape (JSON)

```json
[
  {
    "rank": 1,
    "schema_name": "public",
    "table_name": "orders",
    "index_name": "orders_created_at_idx",
    "index_type": "btree",
    "size_bytes": 45678592,
    "size_pretty": "43 MB",
    "scan_count": 12,
    "last_scan": "2026-01-05T14:22:00Z",
    "estimated_bloat_percent": 38.5
  }
]
```

### Plan Options

```
  -H, --host <HOST>               PostgreSQL host
  -p, --port <PORT>               PostgreSQL port
      --database <DATABASE>       Database name
  -U, --username <USERNAME>       Username
  -P, --password <PASSWORD>       Password
  -s, --schema <SCHEMA>           Schema name(s), comma-separated
      --discover-all-schemas      Discover all user schemas automatically
      --sort-by <CRITERIA>        Comma-separated ranking criteria: bloat, size, scan-frequency, age [default: bloat]
  -t, --table <TABLE>             Only indexes on tables with this name
      --min-size-gb <GB>          Only indexes of at least this size [default: no limit]
      --max-size-gb <GB>          Only indexes smaller than this size [default: no limit]
      --exclude-indexes <INDEXES> Comma-separated index names to leave out
      --reindex-only-bloated <PERCENTAGE>
                                  Only indexes with estimated bloat at or above this %
      --format <FORMAT>           Output format: json, csv or plan [default: json]
  -o, --output <FILE>             Write output to file instead of stdout
      --force                     With --format plan: overwrite the output file if it exists
      --sslmode <MODE>            SSL mode: disable, require, verify-ca, verify-full [default: disable]
      --ssl-ca-cert <FILE>        Path to CA certificate
      --ssl-client-cert <FILE>    Path to client certificate
      --ssl-client-key <FILE>     Path to client private key
      --config <FILE>             Path to TOML configuration file
```

With `--reindex-only-bloated`, indexes whose bloat cannot be estimated are left out, and their number is reported on stderr. In a TOML file, `table`, `min-size-gb`, `max-size-gb`, `exclude-indexes` and `reindex-only-bloated` affect `plan` only with `format = "plan"` (or `--format plan`): `json` and `csv` output take these filters from the command line only.

## Plan and Apply

Split "decide what to reindex" from "do it":

```bash
# 1. Write a plan file. Read-only: nothing is created or changed in the database.
pg-reindexer plan --database payments --schema public --sort-by bloat,size --format plan -o plan.json

# 2. Review it (you may delete entries), and record its sha256 in your change ticket.

# 3. Preview, then run exactly that list.
pg-reindexer apply --plan plan.json --database payments --dry-run
pg-reindexer apply --plan plan.json --database payments --expect-sha256 <hex from the ticket> --threads 4
```

### What a plan contains

Plain, **non-unique B-tree indexes only**. Primary key indexes, unique indexes (including unique constraints), indexes backing exclusion constraints, other access methods, invalid indexes and temporary `_ccnew` indexes are never planned. This cannot be configured, and `apply` enforces it again from the database catalog, immediately before each rebuild, whatever the file says. Indexes on partitions are included when the partition's schema is planned.

The file is JSON: the cluster's system identifier, server version and database, a record of the selection, and the ordered items (`schema`, `table`, `index`, size, estimated bloat or `null`, scan count and a hash of the index definition). It holds **no SQL and no credentials**; `apply` builds every statement itself. `plan` does not overwrite an existing file without `--force`, and prints the plan id and SHA-256 on stderr. Reading the system identifier needs `EXECUTE` on `pg_control_system()`, which some managed services restrict. With `--format plan`, put every option after the word `plan`.

The `sha256` detects accidental edits and truncation. It is **not a signature**: anyone who can edit the file can recompute it. To tie a run to an approved plan, pass the hash from your approval with `--expect-sha256`; it is compared with a hash computed from the file's content. If you edit a plan (deleting entries is the usual reason), `apply` refuses it unless you add `--allow-modified-plan`, which is logged as a warning and recorded in the logbook. To reorder entries, move them and renumber `seq`, which must increase from entry to entry.

### What apply checks

1. **Before connecting:** the file format, checksum, `--expect-plan-id`, `--expect-sha256`, and age (`--max-plan-age-hours`, default 168; `0` turns the limit off).
2. **The target:** same cluster (system identifier), same PostgreSQL major version, same database, and not a standby. Connection settings are never taken from the file, so name the database with `--database`, `PG_DATABASE` or the config file.
3. **Drift:** every item is compared with the catalog.

| What changed since the plan was made | What happens |
|---|---|
| Index dropped, moved to another table, or definition changed | Skipped, `skipped_plan_drift` |
| Index is now a primary key, unique, exclusion-constraint or non-B-tree index | Skipped, `skipped_plan_drift` |
| Index is invalid or not ready | Skipped, `invalid_index` |
| Index grew by more than 100 % | Warning only |

`--on-drift skip` (default) runs the rest. `--on-drift abort` stops before any work starts if anything would be skipped.

The surviving indexes run **in plan order** through the same engine as a normal run: safety checks, long-transaction check, replica lag throttling, validation, logbook, and optionally `--comment`, `--tablespace` and `--analyze-tables`. With several threads, indexes of one table keep their relative order and different tables run in parallel. A long-running transaction stop exits with code **3**; other failures exit with code 1. As in a normal run, an individual index that fails to rebuild is recorded as `failed` in the logbook.

**Bloat is checked again.** If the plan was made with `--reindex-only-bloated`, `apply` estimates each index again just before rebuilding it, with the threshold recorded in the plan. An index that has dropped below the threshold, for example because something else already rebuilt it, is skipped and logged as `below_bloat_threshold`. As in a normal run, an index whose bloat can no longer be estimated is skipped too, with a warning. These skips are not drift, so `--on-drift abort` does not stop on them. `apply` only ever drops entries this way; it never adds indexes. A plan made without the filter is not checked for bloat. See [Bloat Estimate](#bloat-estimate) for how far to trust the estimate.

`--dry-run` performs every check above, including this one, and prints the statements, **without writing anything**.

### Resuming

```bash
pg-reindexer apply --plan plan.json --database payments --resume
```

`--resume` continues only the unfinished entries of the same plan, with the drift check repeated. A different plan file is refused. A plan older than the age limit needs a higher `--max-plan-age-hours` to be resumed. A normal reindex run never resumes a plan's entries, and **a normal run without `--resume` clears the saved progress of the schemas it runs on**, including a plan's.

### Apply options

`apply --help` lists all of them. The plan is the selection, so selection options (`--schema`, `--table`, `--index-type`, `--exclude-indexes`, size and bloat filters, ordering) are refused; the same keys in a shared config file are ignored with a warning. Options typed before the word `apply` are refused. Execution options work as in a normal run, plus:

| Option | Meaning |
|---|---|
| `--plan <FILE>` | The plan file (required) |
| `--max-plan-age-hours <HOURS>` | Refuse older plans [default: 168; 0 = no limit] |
| `--on-drift <ACTION>` | `skip` (default) or `abort` |
| `--expect-plan-id <UUID>` | Refuse a different plan |
| `--expect-sha256 <HEX>` | Refuse different content |
| `--allow-modified-plan` | Accept a plan that no longer matches its own checksum |

`max-plan-age-hours` and `on-drift` can also be set in the config file; a value typed on the command line wins.

## Configuration File

Instead of providing all settings via CLI arguments, you can use a TOML configuration file:

```bash
pg-reindexer --config config.toml

# CLI arguments override config file values
pg-reindexer --config config.toml --threads 8
```

See `config.example.toml` in the repository for a complete reference. Configuration precedence: CLI arguments → config file → environment variables → defaults. A key the tool does not recognise is reported as a warning (with a suggestion when a known key is close) and otherwise ignored, so a misspelt key does not silently change behaviour without a message.

## Environment Variables

```bash
export PG_HOST=localhost
export PG_PORT=5432
export PG_DATABASE=mydb
export PG_USER=postgres
export PG_PASSWORD=mypassword

# Multiple databases via environment variable
export PG_DATABASE=db1,db2,db3

# .pgpass file
export PGPASSFILE=.pgpass
```

## Command Line Interface

```
PostgreSQL Index Reindexer - Reindexes all indexes in a specific schema or table

Usage: pg-reindexer [OPTIONS] [--schema <SCHEMA> | --discover-all-schemas]

Options:
  -C, --config <FILE>                                   Path to TOML configuration file
  -H, --host <HOST>                                     PostgreSQL host
  -p, --port <PORT>                                     PostgreSQL port
  -d, --database <DATABASE>                             Database name(s), comma-separated
  -U, --username <USERNAME>                             Username
  -P, --password <PASSWORD>                             Password
  -s, --schema <SCHEMA>                                 Schema name(s), comma-separated (max 512)
      --discover-all-schemas                            Discover all user schemas automatically
  -t, --table <TABLE>                                   Target a specific table
  -f, --dry-run                                         Show what would be reindexed without doing it
  -n, --threads <THREADS>                               Concurrent threads (default: 2, max: 32)
  -i, --skip-inactive-replication-slots                 Skip inactive replication slots check
  -r, --skip-sync-replication-connection                Skip sync replication connection check
      --skip-active-vacuums                             Skip active vacuum check
      --max-replica-lag-bytes <BYTES>                   Pause acquisition when replica lag exceeds this threshold
      --max-replica-lag-wait-secs <SECS>                Stop workers if lag persists beyond this limit [default: 1800]
      --pacing-ms <MS>                                  Sleep before each acquisition attempt [default: 10]
  -m, --max-size-gb <MAX_SIZE_GB>                       Maximum index size in GB [default: 1024]
      --min-size-gb <MIN_SIZE_GB>                       Minimum index size in GB [default: 0]
      --analyze-tables <TABLES>                         Comma-separated tables to ANALYZE after reindexing; uses SKIP_LOCKED on PG14+ (fallback on older versions)
      --order-by-size <ORDER>                           Order by size: 'asc' or 'desc'
      --ask-confirmation                                Ask for confirmation before proceeding
      --index-type <INDEX_TYPE>                         'btree', 'constraint', or 'all' [default: btree]
  -w, --maintenance-work-mem-gb <GB>                    Maintenance work mem in GB (max: 32) [default: 1]
  -x, --max-parallel-maintenance-workers <N>            Parallel maintenance workers [default: 2]
  -c, --maintenance-io-concurrency <N>                  Maintenance IO concurrency [default: 10]
      --lock-timeout-seconds <N>                        Lock timeout in seconds, 0 = no timeout [default: 0]
  -l, --log-file <LOG_FILE>                             Log file path [default: reindexer.log]
      --log-format <FORMAT>                             Log format: 'text' or 'json' [default: text]
      --reindex-only-bloated <PERCENTAGE>               Only reindex indexes with estimated bloat at or above this % (indicative, not measured)
      --concurrently                                    Use REINDEX CONCURRENTLY (online) [default: true]
      --clean-orphaned-indexes                          Drop orphaned _ccnew indexes before starting
      --sslmode <MODE>                                  SSL mode: disable, require, verify-ca, verify-full [default: disable]
      --ssl-ca-cert <FILE>                              Path to CA certificate (.pem)
      --ssl-client-cert <FILE>                          Path to client certificate (.pem)
      --ssl-client-key <FILE>                           Path to client private key (.pem)
      --exclude-indexes <INDEXES>                       Comma-separated index names to exclude
      --tablespace <TABLESPACE>                         Rebuild indexes onto this tablespace (REINDEX ... TABLESPACE, requires PG14+)
      --resume                                          Resume from previous state
      --comment                                         Add COMMENT ON INDEX after successful reindex
      --silence-mode                                    Suppress terminal output except startup/completion
  -h, --help                                            Print help
  -V, --version                                         Print version
```

### Index Types

`--index-type` selects which indexes are considered:

| Value | Selects |
|---|---|
| `btree` (default) | B-tree indexes that are neither primary key nor unique indexes |
| `constraint` | Primary key and unique indexes, whatever their access method |
| `all` | Every index that is neither a primary key nor a unique index, whatever its access method |

Primary key and unique indexes are never selected by `btree` or `all`. Use `constraint` to reindex them.

### Long-Running Transactions

Before each index, pg-reindexer looks for transactions in the current database that have been open longer than `--max-transaction-age-seconds` (default 1800, 30 minutes). Only transactions that can stall a rebuild are counted: sessions holding a snapshot or a relation lock, and prepared transactions. A session with only an XID open does not count, and sessions in other databases do not count.

What happens is set by `--long-transaction-action`:

| Value | Behaviour |
|---|---|
| `wait` (default) | Pause picking up new indexes and re-check every 2 seconds. If the transaction is still open after `--long-transaction-wait-secs` (default 60) of continuous waiting, the run stops: remaining indexes are marked skipped, nothing more is reindexed, and the process exits with code **3**. Resume with `--resume`. |
| `warn` | Log the offending sessions (at most once a minute) and carry on. |
| `abort` | Refuse to start if one is found at the start of the run, or stop before the next index otherwise. Exit code 3. |

**Behaviour change:** with the default `wait`, a run on a database where a transaction older than 30 minutes is open now pauses for 60 seconds and then stops with code 3, where earlier versions carried on (and could stall inside `REINDEX`). Use `--long-transaction-action warn` to restore the old "never stops" behaviour, or `--max-transaction-age-seconds 0` to turn the check off.

The log names each offender by process id, user, application, client address, state and age. Query text is never logged. Sessions of roles that cannot see other users' activity are reported as "not visible to this role"; the check never reports a clean result it could not observe. Grant `pg_read_all_stats` or `pg_monitor` to see every session. Prepared transactions are never resolved by pg-reindexer: a DBA must run `COMMIT PREPARED` or `ROLLBACK PREPARED`.

`--dry-run` runs the check and reports what a real run would do.

### Bloat Estimate

`--reindex-only-bloated` and `plan` (`estimated_bloat_percent`) use the same estimate. It compares the pages a B-tree index has with the pages its live entries would need at its fillfactor, using `reltuples` and the column widths in `pg_stats`. No extension is needed. It is an estimate, not a measurement:

- It is only as fresh as the statistics. Run `ANALYZE` after large changes.
- A healthy index can read above zero (about 13% was seen for a three-column index), so very low thresholds can select healthy indexes.
- It can read **too low** for indexes with many duplicate values (B-tree deduplication, PostgreSQL 13+) and for mostly-NULL columns, so such an index may be skipped although a rebuild would shrink it.
- It is **unknown** for non-B-tree indexes, one-page indexes, indexes on `name` columns, never-analyzed tables, and tables whose statistics the role cannot read (it needs `SELECT` on the table). Expression indexes need an `ANALYZE` after they are created. With `--reindex-only-bloated`, an index with unknown bloat is skipped with a warning. `plan` reports `null` (empty in CSV) and ranks it as 0.

`--dry-run` applies the same filter: it lists only the indexes that qualify, says why each other index would be skipped, and writes nothing to the logbook. The preview reflects statistics at that moment, so a later run can differ.

For exact figures use `pgstatindex` from the `pgstattuple` extension.

### Lock Timeout

`--lock-timeout-seconds` sets the session `lock_timeout`. The default `0` means no timeout: a reindex waits for as long as it takes to get its lock, so on a busy table it can queue behind long-running transactions. Set a positive value to give up after that many seconds instead; the retry logic then applies.

## Key Features

- **Multi-threading**: 1–32 configurable threads; same-table indexes are never processed concurrently
- **Non-blocking**: Uses `REINDEX INDEX CONCURRENTLY` by default to avoid downtime
- **Safety checks**: Detects active vacuums, inactive replication slots, and sync replication before proceeding
- **Tablespace targeting**: Optional `--tablespace` rebuilds indexes onto a different tablespace via `REINDEX (TABLESPACE ...)`; validated to exist (and requires PG14+) before any work starts
- **Retry logic**: Automatically retries transient errors (lock timeouts, deadlocks, connection issues) up to 3 times
- **Bloat detection**: Filter indexes by bloat ratio to target only indexes that need maintenance. The percentage is an estimate from catalog statistics; see [Bloat Estimate](#bloat-estimate)
- **Resume**: Tracks state in a `reindexer` schema; interrupted sessions can be resumed with `--resume`
- **Graceful shutdown**: SIGINT/SIGTERM resets in-progress indexes to pending for seamless resume
- **Index annotations**: Optional `--comment` stamps each index with a note including when it was last reindexed
- **Multiple databases/schemas**: Comma-separated lists for batch operations across databases or schemas
- **SSL/TLS**: Full certificate support including custom CA and mutual TLS
- **Config file**: TOML configuration with CLI override support
- **Plan subcommand**: Read-only ranked index worklist (JSON/CSV) with multi-criteria scoring — review before you run
- **Plan and apply**: A checksummed plan file, executed in order after drift checks, with its `plan_id` on every logbook row
- **Replica lag throttling**: Adaptive acquisition pause when standby lag exceeds a threshold; hard time limit prevents indefinite waiting
- **Pacing**: Configurable inter-acquisition sleep to reduce platform pressure during live traffic
- **Post-reindex ANALYZE hook**: Optional `--analyze-tables` refreshes planner stats for selected tables that had completed reindex work (PG14+ uses `ANALYZE (SKIP_LOCKED)`, older versions use plain `ANALYZE`)

## Database Schema

The tool automatically creates a `reindexer` schema with two tables:

```sql
CREATE SCHEMA reindexer;

-- Permanent audit log of every reindex operation
CREATE TABLE reindexer.reindex_logbook (
    schema_name      VARCHAR(255) NOT NULL,
    index_name       VARCHAR(255) NOT NULL,
    index_type       VARCHAR(255) NOT NULL,
    reindex_time     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reindex_status   VARCHAR(255) NOT NULL,
    before_size      BIGINT,
    after_size       BIGINT,
    size_change      REAL,
    reindex_duration REAL,
    plan_id          TEXT          -- set for rows written by apply
);

-- Session state for resumable runs (cleared at the start of each fresh run)
CREATE TABLE reindexer.reindex_state (
    id          SERIAL PRIMARY KEY,
    schema_name VARCHAR(255) NOT NULL,
    table_name  VARCHAR(255) NOT NULL,
    index_name  VARCHAR(255) NOT NULL,
    index_type  VARCHAR(255) NOT NULL,
    state       VARCHAR(50)  NOT NULL DEFAULT 'pending',
    session_id  VARCHAR(255),
    created_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    plan_id     TEXT,         -- set for rows saved by apply
    UNIQUE (schema_name, index_name)
);

CREATE INDEX idx_reindex_state_state      ON reindexer.reindex_state (state);
CREATE INDEX idx_reindex_state_session_id ON reindexer.reindex_state (session_id);
```

**Upgrading:** tables made by earlier versions get the nullable `plan_id` columns automatically at the start of the next run. Existing rows are not changed, and older binaries keep working with the new columns. Adding a column needs ownership of the table: without it a normal run logs a warning and continues, while `apply` stops.

### Logbook Status Values

| Status | Description |
|--------|-------------|
| `success` | Successfully reindexed and validated |
| `validation_failed` | Reindexing completed but validation failed |
| `failed` | Failed after all retry attempts |
| `skipped` | Skipped due to active vacuum, replication slot, or sync replication |
| `below_bloat_threshold` | Estimated bloat below the threshold, or bloat could not be estimated (the log says which) |
| `invalid_index` | Index was found to be invalid |
| `excluded` | Excluded via `--exclude-indexes` |
| `skipped_plan_drift` | `apply`: the index no longer matches the plan (the log says why) |
| `plan_override` | `apply`: the run accepted a modified plan (`--allow-modified-plan`); one row per run, with `*` as schema and index |

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Support

For issues and questions, please open an issue on the project repository.
