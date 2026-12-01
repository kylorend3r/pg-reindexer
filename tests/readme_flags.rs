//! Documentation drift guard: every `--flag` mentioned in README.md must exist
//! in the `--help` output of the main command or of a subcommand.
//! No database needed.

use assert_cmd::Command;
use std::collections::BTreeSet;

#[allow(deprecated)] // cargo_bin is deprecated but still works for our use case
fn help_of(args: &[&str]) -> String {
    let out = Command::cargo_bin("pg-reindexer")
        .unwrap()
        .args(args)
        .output()
        .expect("failed to run pg-reindexer --help");
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

/// Extracts `--long-flag` tokens (lowercase letters, digits, hyphens) from text.
fn long_flags(text: &str) -> BTreeSet<String> {
    let mut flags = BTreeSet::new();
    for token in text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-')) {
        if let Some(name) = token.strip_prefix("--") {
            if name.starts_with(|c: char| c.is_ascii_lowercase()) && !name.ends_with('-') {
                flags.insert(format!("--{name}"));
            }
        }
    }
    flags
}

#[test]
fn readme_only_documents_flags_that_exist() {
    let readme = include_str!("../README.md");
    let known = format!(
        "{}\n{}\n{}",
        help_of(&["--help"]),
        help_of(&["plan", "--help"]),
        help_of(&["apply", "--help"])
    );

    // Flags that belong to other tools the README shows (cargo build --release).
    const OTHER_TOOLS: &[&str] = &["--release"];

    let missing: Vec<String> = long_flags(readme)
        .into_iter()
        .filter(|flag| !OTHER_TOOLS.contains(&flag.as_str()))
        .filter(|flag| !known.contains(flag.as_str()))
        .collect();

    assert!(
        missing.is_empty(),
        "README.md mentions flags that do not appear in --help output: {:?}",
        missing
    );
}
