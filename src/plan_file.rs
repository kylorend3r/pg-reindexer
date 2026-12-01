//! The plan file: a self-describing, ordered worklist written by `plan --format plan` and
//! executed by `apply`.
//!
//! A plan holds identifiers and metadata only, never SQL. Its `sha256` detects accidental
//! edits and truncation; it is an integrity check, not a signature.

use crate::config::MAX_BLOAT_THRESHOLD_PERCENTAGE;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

pub const FORMAT_VERSION: u32 = 1;
/// Largest plan file that is written or read
pub const MAX_PLAN_FILE_BYTES: u64 = 64 * 1024 * 1024;
/// Largest number of indexes in one plan
pub const MAX_PLAN_ITEMS: usize = 100_000;
/// The only access method a plan may contain
pub const PLAN_ACCESS_METHOD: &str = "btree";
/// Name of the bloat estimator recorded in new plans
pub const BLOAT_METHOD: &str = "btree_catalog_estimate_v1";
/// How far in the future `generated_at` may be before it is treated as wrong (clock skew)
const MAX_CLOCK_SKEW_SECS: i64 = 300;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanFile {
    pub format_version: u32,
    pub plan_id: String,
    pub generated_at: String,
    pub tool_version: String,
    pub source: PlanSource,
    pub selection: PlanSelection,
    pub items: Vec<PlanItem>,
    pub sha256: String,
}

/// Where the plan was made. Host and port are for display only: `apply` never connects with
/// them, and no credentials are ever stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanSource {
    pub database: String,
    pub host: String,
    pub port: u16,
    pub server_version_num: i32,
    pub system_identifier: String,
}

/// How the candidates were chosen. A record only: `apply` runs `items` and does not re-select.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanSelection {
    pub schemas: Vec<String>,
    pub table: Option<String>,
    pub access_method: String,
    pub min_size_gb: Option<u64>,
    pub max_size_gb: Option<u64>,
    pub exclude_indexes: Vec<String>,
    pub reindex_only_bloated: Option<u8>,
    pub sort_by: Vec<String>,
    pub bloat_method: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanItem {
    /// Position in the worklist; strictly increasing, gaps are fine (entries may be deleted)
    pub seq: u64,
    pub schema: String,
    pub table: String,
    pub index: String,
    pub access_method: String,
    pub size_bytes: i64,
    /// `null` means unknown, never 0
    pub estimated_bloat_percent: Option<f64>,
    pub scan_count: i64,
    /// `md5(pg_get_indexdef(oid))`, taken with `search_path = pg_catalog`
    pub indexdef_md5: String,
}

impl PlanFile {
    /// SHA-256 of the canonical form of everything except `sha256`: compact JSON with object
    /// keys sorted, and every field present (`null` rather than omitted). Whitespace and key
    /// order in the file therefore do not matter.
    pub fn content_sha256(&self) -> Result<String> {
        let mut value = serde_json::to_value(self).context("Failed to serialize the plan")?;
        if let Some(object) = value.as_object_mut() {
            object.remove("sha256");
        }
        let canonical = serde_json::to_vec(&value).context("Failed to serialize the plan")?;
        Ok(Sha256::digest(&canonical)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect())
    }

    /// Records the checksum of the current content
    pub fn seal(&mut self) -> Result<()> {
        self.sha256 = self.content_sha256()?;
        Ok(())
    }

    /// The file contents, checked against the same limits the reader applies
    pub fn to_json(&self) -> Result<String> {
        self.validate()?;
        let mut json = serde_json::to_string_pretty(self).context("Failed to serialize the plan")?;
        json.push('\n');
        if json.len() as u64 > MAX_PLAN_FILE_BYTES {
            anyhow::bail!(
                "The plan is {} bytes, over the {} byte limit. Plan fewer schemas or filter the selection.",
                json.len(),
                MAX_PLAN_FILE_BYTES
            );
        }
        Ok(json)
    }

    /// Parses and validates a plan. The checksum is not compared here, because the caller
    /// decides whether a modified plan is acceptable.
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        if bytes.len() as u64 > MAX_PLAN_FILE_BYTES {
            anyhow::bail!("Plan file is larger than the {} byte limit", MAX_PLAN_FILE_BYTES);
        }
        // Read the version first, so that a newer format is reported as such and not as an
        // unknown field
        #[derive(Deserialize)]
        struct VersionOnly {
            format_version: u32,
        }
        let version: VersionOnly = serde_json::from_slice(bytes)
            .context("Not a plan file: expected a JSON object with a 'format_version'")?;
        if version.format_version != FORMAT_VERSION {
            anyhow::bail!(
                "Unsupported plan format_version {} (this build reads version {})",
                version.format_version,
                FORMAT_VERSION
            );
        }
        let plan: Self = serde_json::from_slice(bytes).context("Invalid plan file")?;
        plan.validate()?;
        Ok(plan)
    }

    /// Reads a plan file, never taking in more than the size limit
    pub fn read(path: &str) -> Result<Self> {
        let file = std::fs::File::open(path)
            .with_context(|| format!("Failed to open plan file: {path}"))?;
        let metadata = file
            .metadata()
            .with_context(|| format!("Failed to read plan file: {path}"))?;
        if !metadata.is_file() {
            anyhow::bail!("Plan file is not a regular file: {path}");
        }
        let mut bytes = Vec::new();
        file.take(MAX_PLAN_FILE_BYTES + 1)
            .read_to_end(&mut bytes)
            .with_context(|| format!("Failed to read plan file: {path}"))?;
        Self::parse(&bytes).with_context(|| format!("Rejected plan file: {path}"))
    }

    fn validate(&self) -> Result<()> {
        if uuid::Uuid::parse_str(&self.plan_id).is_err() {
            anyhow::bail!("plan_id is not a UUID: '{}'", self.plan_id);
        }
        self.generated_at()?;
        if self.selection.reindex_only_bloated.is_some_and(|t| t > MAX_BLOAT_THRESHOLD_PERCENTAGE) {
            anyhow::bail!("selection.reindex_only_bloated must be between 0 and {MAX_BLOAT_THRESHOLD_PERCENTAGE}");
        }
        if self.source.database.is_empty() || self.source.system_identifier.is_empty() {
            anyhow::bail!("source.database and source.system_identifier must not be empty");
        }
        if self.items.len() > MAX_PLAN_ITEMS {
            anyhow::bail!(
                "The plan has {} items, over the limit of {}",
                self.items.len(),
                MAX_PLAN_ITEMS
            );
        }
        let mut seen = HashSet::new();
        let mut previous_seq = None;
        for item in &self.items {
            for (field, value) in [("schema", &item.schema), ("table", &item.table), ("index", &item.index)] {
                if value.is_empty() || value.contains('\0') {
                    anyhow::bail!("Item {}: '{}' is empty or contains a NUL byte", item.seq, field);
                }
            }
            if item.indexdef_md5.len() != 32 || !item.indexdef_md5.bytes().all(|b| b.is_ascii_hexdigit()) {
                anyhow::bail!("Item {}: indexdef_md5 is not an MD5 hex digest", item.seq);
            }
            if item.estimated_bloat_percent.is_some_and(|p| !p.is_finite()) {
                anyhow::bail!("Item {}: estimated_bloat_percent is not a number", item.seq);
            }
            if previous_seq.is_some_and(|previous| item.seq <= previous) {
                anyhow::bail!(
                    "Item {}: 'seq' must increase from item to item. To reorder entries, renumber them.",
                    item.seq
                );
            }
            previous_seq = Some(item.seq);
            if !seen.insert((item.schema.as_str(), item.index.as_str())) {
                anyhow::bail!("Index {}.{} is listed more than once", item.schema, item.index);
            }
        }
        Ok(())
    }

    pub fn generated_at(&self) -> Result<DateTime<Utc>> {
        DateTime::parse_from_rfc3339(&self.generated_at)
            .map(|t| t.with_timezone(&Utc))
            .with_context(|| format!("generated_at is not an RFC 3339 timestamp: '{}'", self.generated_at))
    }

    /// Rejects a plan older than `max_age_hours`. 0 turns the limit off.
    pub fn check_age(&self, now: DateTime<Utc>, max_age_hours: u64) -> Result<()> {
        if max_age_hours == 0 {
            return Ok(());
        }
        let age_secs = (now - self.generated_at()?).num_seconds();
        if age_secs < -MAX_CLOCK_SKEW_SECS {
            anyhow::bail!(
                "The plan is dated in the future ({}). Check the clocks of both machines.",
                self.generated_at
            );
        }
        let limit_secs = max_age_hours.saturating_mul(3600).min(i64::MAX as u64) as i64;
        if age_secs > limit_secs {
            anyhow::bail!(
                "The plan is too old: generated at {}, {:.1} hours ago, limit {} hours. \
                 Make a new plan, or raise --max-plan-age-hours.",
                self.generated_at,
                age_secs as f64 / 3600.0,
                max_age_hours
            );
        }
        Ok(())
    }
}

/// Fails if `path` exists and `force` is not set
pub fn check_output_free(path: &str, force: bool) -> Result<()> {
    if !force && Path::new(path).symlink_metadata().is_ok() {
        anyhow::bail!("Output file '{path}' already exists. Use --force to overwrite it.");
    }
    Ok(())
}

/// Writes `contents` to a temporary file next to `path`, then moves it into place, so that
/// `path` never holds a partial plan. Without `force` an existing file is left alone, even
/// one created while the plan was being written.
pub fn write_atomic(path: &str, contents: &str, force: bool) -> Result<()> {
    check_output_free(path, force)?;
    let target = Path::new(path);
    let file_name = target
        .file_name()
        .with_context(|| format!("Not a file path: {path}"))?
        .to_string_lossy();
    let temp: PathBuf = target.with_file_name(format!(".{file_name}.{}.tmp", uuid::Uuid::new_v4()));

    let result = (|| -> Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)
            .with_context(|| format!("Failed to create a temporary file next to '{path}'"))?;
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        if !force {
            // A hard link fails if the target exists, unlike a rename
            match std::fs::hard_link(&temp, target) {
                Ok(()) => return Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    anyhow::bail!("Output file '{path}' already exists. Use --force to overwrite it.")
                }
                // The file system has no hard links: check again and rename
                Err(_) => check_output_free(path, force)?,
            }
        }
        std::fs::rename(&temp, target)?;
        Ok(())
    })();
    let _ = std::fs::remove_file(&temp);
    result.with_context(|| format!("Failed to write '{path}'"))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn item(seq: u64, schema: &str, table: &str, index: &str) -> PlanItem {
        PlanItem {
            seq,
            schema: schema.into(),
            table: table.into(),
            index: index.into(),
            access_method: "btree".into(),
            size_bytes: 8192 * seq as i64,
            estimated_bloat_percent: Some(38.51),
            scan_count: 12,
            indexdef_md5: "9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c".into(),
        }
    }

    pub(crate) fn plan(items: Vec<PlanItem>) -> PlanFile {
        let mut plan = PlanFile {
            format_version: FORMAT_VERSION,
            plan_id: "0b6f6c1e-4f4b-4a53-9d5e-3c1f0c9b7a11".into(),
            generated_at: "2026-11-29T09:00:00Z".into(),
            tool_version: "5.2.0".into(),
            source: PlanSource {
                database: "payments".into(),
                host: "db01".into(),
                port: 5432,
                server_version_num: 180001,
                system_identifier: "7312000000000000000".into(),
            },
            selection: PlanSelection {
                schemas: vec!["public".into()],
                table: None,
                access_method: PLAN_ACCESS_METHOD.into(),
                min_size_gb: None,
                max_size_gb: Some(1024),
                exclude_indexes: vec![],
                reindex_only_bloated: Some(20),
                sort_by: vec!["bloat".into(), "size".into()],
                bloat_method: BLOAT_METHOD.into(),
            },
            items,
            sha256: String::new(),
        };
        plan.seal().unwrap();
        plan
    }

    fn two_items() -> PlanFile {
        let mut second = item(2, "public", "orders", "orders_b_idx");
        second.estimated_bloat_percent = None;
        plan(vec![item(1, "public", "orders", "orders_a_idx"), second])
    }

    fn parse_error(text: &str) -> String {
        format!("{:#}", PlanFile::parse(text.as_bytes()).unwrap_err())
    }

    #[test]
    fn round_trip_keeps_content_and_checksum() {
        let original = two_items();
        let parsed = PlanFile::parse(original.to_json().unwrap().as_bytes()).unwrap();
        assert_eq!(parsed, original);
        assert_eq!(parsed.content_sha256().unwrap(), original.sha256);
        assert_eq!(original.sha256.len(), 64);
    }

    #[test]
    fn unknown_bloat_is_written_as_null_and_covered_by_the_checksum() {
        let original = two_items();
        let json = original.to_json().unwrap();
        assert!(json.contains("\"estimated_bloat_percent\": null"), "{json}");
        let parsed = PlanFile::parse(json.as_bytes()).unwrap();
        assert_eq!(parsed.items[1].estimated_bloat_percent, None);
        assert_eq!(parsed.content_sha256().unwrap(), original.sha256);

        let mut zeroed = parsed;
        zeroed.items[1].estimated_bloat_percent = Some(0.0);
        assert_ne!(zeroed.content_sha256().unwrap(), original.sha256, "unknown is not 0");
    }

    #[test]
    fn checksum_ignores_layout_and_changes_on_any_edit() {
        let original = two_items();
        let value: serde_json::Value = serde_json::from_str(&original.to_json().unwrap()).unwrap();
        // Compact, with keys re-ordered
        let reparsed = PlanFile::parse(serde_json::to_string(&value).unwrap().as_bytes()).unwrap();
        assert_eq!(reparsed.content_sha256().unwrap(), original.sha256);

        type Edit = fn(&mut PlanFile);
        let edits: [(&str, Edit); 7] = [
            ("remove an item", |p| { p.items.pop(); }),
            ("index name", |p| p.items[0].index.push('x')),
            ("size", |p| p.items[0].size_bytes += 1),
            ("definition hash", |p| p.items[1].indexdef_md5 = "0".repeat(32)),
            ("database", |p| p.source.database = "other".into()),
            ("generated_at", |p| p.generated_at = "2030-01-01T00:00:00Z".into()),
            ("selection", |p| p.selection.reindex_only_bloated = None),
        ];
        for (label, edit) in edits {
            let mut changed = original.clone();
            edit(&mut changed);
            assert_ne!(changed.content_sha256().unwrap(), original.sha256, "{label}");
        }
    }

    #[test]
    fn unknown_fields_are_rejected_at_every_level() {
        let json = two_items().to_json().unwrap();
        for (from, to) in [
            ("\"tool_version\"", "\"sql\": \"DROP TABLE t\", \"tool_version\""),
            ("\"database\"", "\"password\": \"x\", \"database\""),
            ("\"bloat_method\"", "\"extra\": 1, \"bloat_method\""),
            ("\"scan_count\"", "\"statement\": \"x\", \"scan_count\""),
        ] {
            let message = parse_error(&json.replacen(from, to, 1));
            assert!(message.contains("unknown field"), "{message}");
        }
    }

    #[test]
    fn other_format_versions_are_named() {
        let json = two_items().to_json().unwrap();
        let newer = json.replace("\"format_version\": 1", "\"format_version\": 2, \"new_field\": true");
        assert!(parse_error(&newer).contains("Unsupported plan format_version 2"));
    }

    #[test]
    fn garbage_empty_and_truncated_input_is_rejected() {
        let json = two_items().to_json().unwrap();
        for text in ["", "not json", "[]", "{}", &json[..json.len() / 2]] {
            assert!(PlanFile::parse(text.as_bytes()).is_err(), "{text:?}");
        }
    }

    #[test]
    fn structural_rules_are_enforced() {
        let check = |edit: fn(&mut PlanFile), expected: &str| {
            let mut bad = two_items();
            edit(&mut bad);
            let message = parse_error(&serde_json::to_string(&bad).unwrap());
            assert!(message.contains(expected), "{message}");
        };
        check(|p| p.plan_id = "abc".into(), "not a UUID");
        check(|p| p.generated_at = "yesterday".into(), "RFC 3339");
        check(|p| p.selection.reindex_only_bloated = Some(101), "between 0 and 100");
        check(|p| p.items[0].index.clear(), "empty or contains a NUL");
        check(|p| p.items[0].schema.push('\0'), "empty or contains a NUL");
        check(|p| p.items[0].indexdef_md5 = "zz".into(), "MD5");
        check(|p| p.items.swap(0, 1), "must increase");
        check(|p| p.items[1].index = "orders_a_idx".into(), "more than once");
    }

    #[test]
    fn gaps_in_seq_are_allowed_so_entries_can_be_deleted() {
        let plan = plan(vec![item(2, "s", "t", "a"), item(9, "s", "t", "b")]);
        PlanFile::parse(plan.to_json().unwrap().as_bytes()).unwrap();
    }

    #[test]
    fn size_and_item_limits_are_enforced() {
        let oversize = vec![b' '; MAX_PLAN_FILE_BYTES as usize + 1];
        assert!(format!("{}", PlanFile::parse(&oversize).unwrap_err()).contains("byte limit"));

        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("big.json");
        std::fs::File::create(&path).unwrap().set_len(MAX_PLAN_FILE_BYTES + 1).unwrap();
        let message = format!("{:#}", PlanFile::read(path.to_str().unwrap()).unwrap_err());
        assert!(message.contains("byte limit"), "{message}");

        let mut many = two_items();
        many.items = (0..=MAX_PLAN_ITEMS as u64)
            .map(|i| item(i + 1, "s", "t", &format!("i{i}")))
            .collect();
        let message = format!("{}", many.to_json().unwrap_err());
        assert!(message.contains("over the limit"), "{message}");
    }

    #[test]
    fn age_limit_boundaries() {
        let plan = two_items();
        let made = plan.generated_at().unwrap();
        let at = |secs: i64| made + chrono::Duration::seconds(secs);
        assert!(plan.check_age(at(0), 168).is_ok());
        assert!(plan.check_age(at(168 * 3600), 168).is_ok(), "exactly the limit is allowed");
        assert!(plan.check_age(at(168 * 3600 + 1), 168).is_err());
        assert!(plan.check_age(at(3601), 1).is_err());
        assert!(plan.check_age(at(10_000 * 3600), 0).is_ok(), "0 turns the limit off");
        assert!(plan.check_age(at(10_000 * 3600), u64::MAX).is_ok(), "no overflow");
        assert!(plan.check_age(at(-MAX_CLOCK_SKEW_SECS), 1).is_ok());
        assert!(plan.check_age(at(-MAX_CLOCK_SKEW_SECS - 1), 1).is_err());
    }

    #[test]
    fn atomic_write_refuses_to_overwrite_without_force() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("plan.json");
        let path = path.to_str().unwrap();
        write_atomic(path, "first", false).unwrap();
        let message = format!("{:#}", write_atomic(path, "second", false).unwrap_err());
        assert!(message.contains("--force"), "{message}");
        assert_eq!(std::fs::read_to_string(path).unwrap(), "first");
        write_atomic(path, "third", true).unwrap();
        assert_eq!(std::fs::read_to_string(path).unwrap(), "third");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "no temporary file is left");
    }
}
