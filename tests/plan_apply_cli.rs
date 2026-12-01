//! CLI tests for `apply` and `plan --format plan` that need no database.
//!
//! The server address points at a closed port, so any attempt to connect fails with a
//! connection error. A test that sees the validation error instead has proved that the plan
//! was rejected before any connection.

use assert_cmd::Command;
use jiff::{SignedDuration, Timestamp};
use pg_reindexer::plan_file::{PlanFile, PlanItem, PlanSelection, PlanSource};
use predicates::prelude::*;
use predicates::str::contains;
use tempfile::TempDir;

struct Workspace {
    dir: TempDir,
}

impl Workspace {
    fn new() -> Self {
        Self { dir: TempDir::new().unwrap() }
    }

    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).to_str().unwrap().to_string()
    }

    fn write(&self, name: &str, contents: &str) -> String {
        let path = self.path(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    fn write_plan(&self, plan: &PlanFile) -> String {
        self.write("plan.json", &serde_json::to_string_pretty(plan).unwrap())
    }

    #[allow(deprecated)]
    fn command(&self) -> Command {
        let mut command = Command::cargo_bin("pg-reindexer").unwrap();
        command.env_clear().current_dir(self.dir.path());
        command
    }

    /// `apply` on `plan_path` against the closed port
    fn apply(&self, plan_path: &str, extra: &[&str]) -> assert_cmd::assert::Assert {
        self.command()
            .args(["apply", "--plan", plan_path, "--host", "127.0.0.1", "--port", "1"])
            .args(extra)
            .assert()
    }
}

fn plan_made(age: SignedDuration) -> PlanFile {
    let mut plan = PlanFile {
        format_version: 1,
        plan_id: "0b6f6c1e-4f4b-4a53-9d5e-3c1f0c9b7a11".into(),
        generated_at: (Timestamp::now() - age).strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
        tool_version: env!("CARGO_PKG_VERSION").into(),
        source: PlanSource {
            database: "payments".into(),
            host: "db01".into(),
            port: 5432,
            server_version_num: 160000,
            system_identifier: "1".into(),
        },
        selection: PlanSelection {
            schemas: vec!["public".into()],
            table: None,
            access_method: "btree".into(),
            min_size_gb: None,
            max_size_gb: None,
            exclude_indexes: vec![],
            reindex_only_bloated: None,
            sort_by: vec!["bloat".into()],
            bloat_method: "btree_catalog_estimate_v1".into(),
        },
        items: vec![PlanItem {
            seq: 1,
            schema: "public".into(),
            table: "orders".into(),
            index: "orders_created_at_idx".into(),
            access_method: "btree".into(),
            size_bytes: 8192,
            estimated_bloat_percent: None,
            scan_count: 0,
            indexdef_md5: "0".repeat(32),
        }],
        sha256: String::new(),
    };
    plan.seal().unwrap();
    plan
}

fn fresh_plan() -> PlanFile {
    plan_made(SignedDuration::from_mins(1))
}

/// Fails with `message`, without having tried to connect
fn rejected_offline(assert: assert_cmd::assert::Assert, message: &str) {
    assert
        .failure()
        .stderr(contains(message))
        .stderr(contains("connect").not())
        .stdout(contains("Creating connection").not());
}

#[test]
fn a_valid_plan_gets_as_far_as_connecting() {
    // The control for every `rejected_offline` test
    let ws = Workspace::new();
    let path = ws.write_plan(&fresh_plan());
    ws.apply(&path, &[]).code(1).stdout(contains("Creating connection"));
}

#[test]
fn apply_requires_a_plan() {
    Workspace::new().command().arg("apply").assert().code(2).stderr(contains("--plan"));
}

#[test]
fn selection_flags_conflict_with_the_plan() {
    let ws = Workspace::new();
    for flags in [
        ["--schema", "public"],
        ["--index-type", "all"],
        ["--exclude-indexes", "i"],
        ["--table", "t"],
        ["--reindex-only-bloated", "20"],
    ] {
        ws.command()
            .args(["apply", "--plan", "p.json"])
            .args(flags)
            .assert()
            .code(2)
            .stderr(contains("cannot be used with"));
    }
}

#[test]
fn options_before_the_subcommand_are_refused_not_ignored() {
    let ws = Workspace::new();
    let path = ws.write_plan(&fresh_plan());
    for flags in [vec!["--dry-run"], vec!["--schema", "public"], vec!["--threads", "8"]] {
        let assert = ws.command().args(&flags).args(["apply", "--plan", &path]).assert();
        rejected_offline(assert, "Put options after 'apply'");
    }
    ws.command()
        .args(["--index-type", "all", "plan", "--schema", "s", "--format", "plan"])
        .assert()
        .failure()
        .stderr(contains("Not accepted before it: --index-type"));
}

#[test]
fn index_type_is_not_a_plan_option() {
    Workspace::new()
        .command()
        .args(["plan", "--schema", "s", "--format", "plan", "--index-type", "all"])
        .assert()
        .code(2);
}

#[test]
fn missing_garbage_and_empty_files_are_rejected_offline() {
    let ws = Workspace::new();
    rejected_offline(ws.apply(&ws.path("absent.json"), &[]), "Failed to open plan file");
    for contents in ["", "not a plan", "[]"] {
        let path = ws.write("bad.json", contents);
        rejected_offline(ws.apply(&path, &[]), "Not a plan file");
    }
    rejected_offline(ws.apply(ws.dir.path().to_str().unwrap(), &[]), "not a regular file");
}

#[test]
fn wrong_format_version_is_rejected_offline() {
    let ws = Workspace::new();
    let mut plan = fresh_plan();
    plan.format_version = 99;
    rejected_offline(ws.apply(&ws.write_plan(&plan), &[]), "Unsupported plan format_version 99");
}

#[test]
fn tampered_checksum_is_rejected_offline_unless_allowed() {
    let ws = Workspace::new();
    let mut plan = fresh_plan();
    plan.items[0].index = "orders_pkey".into();
    let path = ws.write_plan(&plan);
    rejected_offline(ws.apply(&path, &[]), "Checksum mismatch");
    ws.apply(&path, &["--allow-modified-plan"])
        .code(1)
        .stdout(contains("MODIFIED plan"))
        .stdout(contains("Creating connection"));
}

#[test]
fn expired_plan_is_rejected_offline() {
    let ws = Workspace::new();
    let path = ws.write_plan(&plan_made(SignedDuration::from_hours(169)));
    rejected_offline(ws.apply(&path, &[]), "too old");
    ws.apply(&path, &["--max-plan-age-hours", "200"]).stdout(contains("Creating connection"));
    ws.apply(&path, &["--max-plan-age-hours", "0"])
        .stdout(contains("age limit is off"))
        .stdout(contains("Creating connection"));
}

#[test]
fn plan_age_limit_from_the_config_file_and_the_command_line() {
    let ws = Workspace::new();
    let path = ws.write_plan(&plan_made(SignedDuration::from_hours(10)));
    let strict = ws.write("strict.toml", "max-plan-age-hours = 5\n");
    rejected_offline(ws.apply(&path, &["--config", &strict]), "limit 5 hours");
    // Typed on the command line wins, even when it equals the default
    ws.apply(&path, &["--config", &strict, "--max-plan-age-hours", "168"])
        .stdout(contains("Creating connection"));
    let off = ws.write("off.toml", "max-plan-age-hours = 0\n");
    ws.apply(&path, &["--config", &off]).stdout(contains("age limit is off"));
}

#[test]
fn expectations_are_enforced_offline() {
    let ws = Workspace::new();
    let plan = fresh_plan();
    let path = ws.write_plan(&plan);
    rejected_offline(ws.apply(&path, &["--expect-sha256", &"0".repeat(64)]), "--expect-sha256 mismatch");
    rejected_offline(
        ws.apply(&path, &["--expect-plan-id", "00000000-0000-0000-0000-000000000000"]),
        "--expect-plan-id mismatch",
    );
    ws.apply(&path, &["--expect-sha256", &plan.sha256, "--expect-plan-id", &plan.plan_id])
        .stdout(contains("Creating connection"));
}

#[test]
fn unknown_on_drift_value_is_rejected() {
    Workspace::new()
        .command()
        .args(["apply", "--plan", "p", "--on-drift", "ignore"])
        .assert()
        .code(2)
        .stderr(contains("skip, abort"));
}

#[test]
fn apply_says_that_selection_settings_in_a_shared_config_are_ignored() {
    let ws = Workspace::new();
    let path = ws.write_plan(&fresh_plan());
    let config = ws.write("shared.toml", "exclude-indexes = \"orders_created_at_idx\"\nschema = \"public\"\nthreds = 2\n");
    ws.apply(&path, &["--config", &config])
        .stdout(contains("apply ignores these selection settings"))
        .stdout(contains("schema, exclude-indexes"))
        .stdout(contains("Unknown key 'threds'"));
}

#[test]
fn plan_does_not_overwrite_a_plan_file_without_force() {
    let ws = Workspace::new();
    let existing = ws.write("existing.json", "keep me");
    let plan = |extra: &[&str]| {
        ws.command()
            .args(["plan", "--schema", "s", "--format", "plan", "--host", "127.0.0.1", "--port", "1"])
            .args(["--output", &existing])
            .args(extra)
            .assert()
            .failure()
    };
    plan(&[]).stderr(contains("--force")).stderr(contains("connect").not());
    // With --force it gets as far as connecting, and a failed run leaves the file alone
    plan(&["--force"]).stderr(contains("connect"));
    assert_eq!(std::fs::read_to_string(&existing).unwrap(), "keep me");
}

#[test]
fn plan_rejects_impossible_filters_before_connecting() {
    let ws = Workspace::new();
    for (extra, message) in [
        (vec!["--reindex-only-bloated", "101"], "between 0 and 100"),
        (vec!["--min-size-gb", "5", "--max-size-gb", "1"], "cannot be greater"),
    ] {
        let assert = ws.command().args(["plan", "--schema", "s", "--port", "1"]).args(extra).assert();
        rejected_offline(assert, message);
    }
}
