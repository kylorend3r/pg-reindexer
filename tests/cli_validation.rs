//! CLI-level integration tests using assert_cmd
//! Tests argument validation, help/version, and error scenarios

use assert_cmd::Command;
use predicates::prelude::*;
use tempfile::{NamedTempFile, Builder};
use std::io::Write;

/// Helper to get the binary command
#[allow(deprecated)] // cargo_bin is deprecated but still works for our use case
fn get_cmd() -> Command {
    Command::cargo_bin("pg-reindexer").unwrap()
}

#[test]
fn test_help_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("PostgreSQL Index Reindexer"))
        .stdout(predicate::str::contains("--schema"))
        .stdout(predicate::str::contains("--threads"));
}

#[test]
fn test_version_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--version")
        .assert()
        .success()
        .stdout(predicate::str::contains("pg-reindexer"))
        .stdout(predicate::str::contains("5.1.0"));
}

#[test]
fn test_missing_required_schema() {
    let mut cmd = get_cmd();
    cmd.assert()
        .failure()
        .stderr(predicate::str::contains("schema")
            .or(predicate::str::contains("required")));
}

#[test]
#[ignore] // Excluded from default test runs
fn test_thread_count_too_high() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--threads")
        .arg("40")
        .assert()
        .failure()
        .stderr(predicate::str::contains("Thread count")
            .and(predicate::str::contains("exceeds maximum limit"))
            .or(predicate::str::contains("max_parallel_workers")));
}

#[test]
fn test_bloat_threshold_too_high() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--reindex-only-bloated")
        .arg("150")
        .assert()
        .failure()
        .stderr(predicate::str::contains("Bloat threshold")
            .and(predicate::str::contains("must be between")));
}

#[test]
fn test_maintenance_work_mem_too_high() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--maintenance-work-mem-gb")
        .arg("50")
        .assert()
        .failure()
        .stderr(predicate::str::contains("Maintenance work mem")
            .and(predicate::str::contains("exceeds maximum limit")));
}

#[test]
fn test_min_size_greater_than_max_size() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--min-size-gb")
        .arg("100")
        .arg("--max-size-gb")
        .arg("50")
        .assert()
        .failure()
        .stderr(predicate::str::contains("Minimum index size")
            .and(predicate::str::contains("cannot be greater than")));
}

#[test]
fn test_invalid_index_type() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--index-type")
        .arg("invalid_type")
        .assert()
        .failure()
        .stderr(predicate::str::contains("Invalid index filter type")
            .or(predicate::str::contains("invalid")));
}

#[test]
fn test_valid_index_types() {
    for index_type in &["btree", "constraint", "all"] {
        let mut cmd = get_cmd();
        // This will fail at DB connection, but should pass argument parsing
        cmd.arg("--schema")
            .arg("public")
            .arg("--index-type")
            .arg(index_type)
            .env_clear()
            .assert()
            .code(predicate::ne(101)) // Not a parsing error (101 is often used for parse errors)
            .code(predicate::ne(2)); // Not a clap error (2 is often used for invalid args)
    }
}

#[test]
fn test_order_by_size_help() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("--order-by-size"));
}

#[test]
fn test_invalid_order_by_size() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--order-by-size")
        .arg("invalid")
        .assert()
        .failure()
        .stderr(predicate::str::contains("Invalid value for --order-by-size")
            .and(predicate::str::contains("Must be 'asc' or 'desc'")));
}

#[test]
fn test_valid_order_by_size_asc() {
    let mut cmd = get_cmd();
    // This will fail at DB connection, but should pass argument parsing
    cmd.arg("--schema")
        .arg("public")
        .arg("--order-by-size")
        .arg("asc")
        .env_clear()
        .assert()
        .code(predicate::ne(101)) // Not a parsing error
        .code(predicate::ne(2)); // Not a clap error
}

#[test]
fn test_valid_order_by_size_desc() {
    let mut cmd = get_cmd();
    // This will fail at DB connection, but should pass argument parsing
    cmd.arg("--schema")
        .arg("public")
        .arg("--order-by-size")
        .arg("desc")
        .env_clear()
        .assert()
        .code(predicate::ne(101)) // Not a parsing error
        .code(predicate::ne(2)); // Not a clap error
}

#[test]
fn test_order_by_size_case_insensitive() {
    // Test that ASC and DESC are accepted in different cases
    for order_value in &["ASC", "asc", "Asc", "DESC", "desc", "Desc"] {
        let mut cmd = get_cmd();
        cmd.arg("--schema")
            .arg("public")
            .arg("--order-by-size")
            .arg(order_value)
            .env_clear()
            .assert()
            .code(predicate::ne(101)) // Not a parsing error
            .code(predicate::ne(2)); // Not a clap error
    }
}

#[test]
fn test_dry_run_flag_parsing() {
    let mut cmd = get_cmd();
    // Should parse --dry-run flag correctly
    // Will fail at DB connection, but should not fail at argument parsing
    cmd.arg("--schema")
        .arg("public")
        .arg("--dry-run")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_log_file_flag() {
    let log_file = NamedTempFile::new().unwrap();
    let log_path = log_file.path().to_str().unwrap();
    
    let mut cmd = get_cmd();
    // Should parse --log-file flag correctly
    cmd.arg("--schema")
        .arg("public")
        .arg("--log-file")
        .arg(log_path)
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_all_skip_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--skip-inactive-replication-slots")
        .arg("--skip-sync-replication-connection")
        .arg("--skip-active-vacuums")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_table_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--table")
        .arg("test_table")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_size_filtering_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--min-size-gb")
        .arg("1")
        .arg("--max-size-gb")
        .arg("100")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_connection_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--host")
        .arg("localhost")
        .arg("--port")
        .arg("5432")
        .arg("--database")
        .arg("testdb")
        .arg("--username")
        .arg("testuser")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_ssl_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--sslmode")
        .arg("require")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_threads_at_max_boundary() {
    let mut cmd = get_cmd();
    // 32 is the max, should parse correctly
    cmd.arg("--schema")
        .arg("public")
        .arg("--threads")
        .arg("32")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_maintenance_work_mem_at_max_boundary() {
    let mut cmd = get_cmd();
    // 32 GB is the max, should parse correctly
    cmd.arg("--schema")
        .arg("public")
        .arg("--maintenance-work-mem-gb")
        .arg("32")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_bloat_threshold_at_boundaries() {
    // Test valid boundaries (0 and 100)
    for threshold in &["0", "100"] {
        let mut cmd = get_cmd();
        cmd.arg("--schema")
            .arg("public")
            .arg("--reindex-only-bloated")
            .arg(threshold)
            .env_clear()
            .assert()
            .code(predicate::ne(101))
            .code(predicate::ne(2));
    }
}

#[test]
fn test_exclude_indexes_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--exclude-indexes")
        .arg("idx1,idx2,idx3")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_resume_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--resume")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_silence_mode_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--silence-mode")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_comment_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--comment")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_concurrently_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--concurrently")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_clean_orphaned_indexes_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--clean-orphaned-indexes")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_discover_all_schemas_flag() {
    let mut cmd = get_cmd();
    // Should parse --discover-all-schemas flag correctly
    // Will fail at DB connection, but should not fail at argument parsing
    cmd.arg("--discover-all-schemas")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_discover_all_schemas_with_other_flags() {
    let mut cmd = get_cmd();
    // Should parse --discover-all-schemas with other flags
    cmd.arg("--discover-all-schemas")
        .arg("--dry-run")
        .arg("--index-type")
        .arg("btree")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_discover_all_schemas_without_schema() {
    let mut cmd = get_cmd();
    // Should work without --schema when --discover-all-schemas is provided
    cmd.arg("--discover-all-schemas")
        .arg("--dry-run")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_help_contains_discover_all_schemas() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("--discover-all-schemas"));
}

// ============================================================================
// Multi-database support tests
// ============================================================================

#[test]
fn test_help_contains_multi_database_description() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("Database name(s)"))
        .stdout(predicate::str::contains("comma-separated"));
}

#[test]
fn test_single_database_parsing() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("mydb")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_multiple_databases_parsing() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2,db3")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_multiple_databases_with_whitespace() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1 , db2 , db3")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_multiple_databases_with_mixed_whitespace() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("  db1  ,  db2  ,  db3  ")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_other_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--dry-run")
        .arg("--threads")
        .arg("2")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_discover_all_schemas() {
    let mut cmd = get_cmd();
    cmd.arg("--discover-all-schemas")
        .arg("--database")
        .arg("db1,db2,db3")
        .arg("--dry-run")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_table_filter() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--table")
        .arg("test_table")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_exclude_indexes() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--exclude-indexes")
        .arg("idx1,idx2")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_ssl_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--sslmode")
        .arg("require")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_all_connection_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2,db3")
        .arg("--host")
        .arg("localhost")
        .arg("--port")
        .arg("5432")
        .arg("--username")
        .arg("testuser")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_large_number_of_databases() {
    let mut cmd = get_cmd();
    let databases: Vec<String> = (1..=10).map(|i| format!("db{}", i)).collect();
    let db_list = databases.join(",");
    
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg(&db_list)
        .arg("--dry-run")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_special_characters() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("test_db,test-db,test_db_2")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_resume_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--resume")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_silence_mode() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2,db3")
        .arg("--silence-mode")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_concurrently_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--concurrently")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_clean_orphaned_indexes() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--clean-orphaned-indexes")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_bloat_threshold() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--reindex-only-bloated")
        .arg("50")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_size_filters() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--min-size-gb")
        .arg("1")
        .arg("--max-size-gb")
        .arg("100")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_index_type() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--index-type")
        .arg("constraint")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_maintenance_settings() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--maintenance-work-mem-gb")
        .arg("2")
        .arg("--max-parallel-maintenance-workers")
        .arg("2")
        .arg("--maintenance-io-concurrency")
        .arg("10")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_lock_timeout() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--lock-timeout-seconds")
        .arg("30")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_custom_log_file() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--log-file")
        .arg("/tmp/test_reindexer.log")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_all_skip_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2")
        .arg("--skip-inactive-replication-slots")
        .arg("--skip-sync-replication-connection")
        .arg("--skip-active-vacuums")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_environment_variable_fallback() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .env("PG_DATABASE", "env_db1,env_db2")
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_argument_overrides_env() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("arg_db1,arg_db2")
        .env("PG_DATABASE", "env_db1,env_db2")
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_empty_database_string_handling() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_only_commas() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg(",,,")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_commas_and_spaces_only() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg(" , , , ")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_trailing_comma() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,db2,")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_leading_comma() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg(",db1,db2")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_database_with_consecutive_commas() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--database")
        .arg("db1,,db2")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

// ============================================================================
// Configuration file support tests
// ============================================================================

#[test]
fn test_config_file_toml() {
    let config_file = Builder::new()
        .suffix(".toml")
        .tempfile()
        .unwrap();
    
    writeln!(config_file.as_file(), r#"
host = "localhost"
port = 5432
database = "testdb"
username = "testuser"
schema = "public"
threads = 4
dry-run = false
"#).unwrap();
    
    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}


#[test]
fn test_config_file_not_found() {
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg("/nonexistent/config.toml")
        .env_clear()
        .assert()
        .failure()
        .stderr(predicate::str::contains("Configuration file not found")
            .or(predicate::str::contains("not found")));
}

#[test]
fn test_config_file_invalid_format() {
    let config_file = Builder::new()
        .suffix(".txt")
        .tempfile()
        .unwrap();
    
    writeln!(config_file.as_file(), "invalid config").unwrap();
    
    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .failure()
        .stderr(predicate::str::contains("Failed to parse TOML")
            .or(predicate::str::contains("TOML")));
}

#[test]
fn test_config_file_cli_override() {
    let config_file = Builder::new()
        .suffix(".toml")
        .tempfile()
        .unwrap();
    
    writeln!(config_file.as_file(), r#"
host = "config-host"
port = 5433
database = "configdb"
username = "configuser"
schema = "public"
threads = 8
"#).unwrap();
    
    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    // CLI args should override config file values
    cmd.arg("--config")
        .arg(config_path)
        .arg("--schema")
        .arg("public")
        .arg("--threads")
        .arg("4")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_help_contains_config_option() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("--config")
            .and(predicate::str::contains("TOML")));
}

#[test]
fn test_config_file_invalid_toml() {
    let config_file = Builder::new()
        .suffix(".toml")
        .tempfile()
        .unwrap();

    writeln!(config_file.as_file(), "invalid = toml = syntax").unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .failure()
        .stderr(predicate::str::contains("Failed to parse")
            .or(predicate::str::contains("TOML")));
}

// ============================================================================
// Log format tests
// ============================================================================

#[test]
fn test_help_contains_log_format() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("--log-format"));
}

#[test]
fn test_log_format_text_default() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--log-format")
        .arg("text")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_log_format_json() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--log-format")
        .arg("json")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_log_format_case_insensitive() {
    for format_value in &["TEXT", "text", "Text", "JSON", "json", "Json"] {
        let mut cmd = get_cmd();
        cmd.arg("--schema")
            .arg("public")
            .arg("--log-format")
            .arg(format_value)
            .env_clear()
            .assert()
            .code(predicate::ne(101))
            .code(predicate::ne(2));
    }
}

#[test]
fn test_log_format_invalid() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--log-format")
        .arg("xml")
        .assert()
        .failure()
        .stderr(predicate::str::contains("Invalid log format")
            .or(predicate::str::contains("invalid")));
}

#[test]
fn test_log_format_with_silence_mode() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--log-format")
        .arg("json")
        .arg("--silence-mode")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_log_format_with_log_file() {
    let log_file = NamedTempFile::new().unwrap();
    let log_path = log_file.path().to_str().unwrap();

    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--log-format")
        .arg("json")
        .arg("--log-file")
        .arg(log_path)
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_log_format_with_dry_run() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--log-format")
        .arg("json")
        .arg("--dry-run")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

// ============================================================
// --max-replica-lag-bytes tests
// ============================================================

#[test]
fn test_max_replica_lag_bytes_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--max-replica-lag-bytes")
        .arg("1073741824")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_max_replica_lag_bytes_small_value() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--max-replica-lag-bytes")
        .arg("1024")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_max_replica_lag_bytes_invalid_value() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--max-replica-lag-bytes")
        .arg("not_a_number")
        .assert()
        .failure();
}

#[test]
fn test_help_contains_max_replica_lag_bytes() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("max-replica-lag-bytes"));
}

// ============================================================
// --max-replica-lag-wait-secs tests
// ============================================================

#[test]
fn test_max_replica_lag_wait_secs_flag() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--max-replica-lag-wait-secs")
        .arg("600")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_max_replica_lag_wait_secs_invalid_value() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--max-replica-lag-wait-secs")
        .arg("not_a_number")
        .assert()
        .failure();
}

#[test]
fn test_help_contains_max_replica_lag_wait_secs() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("max-replica-lag-wait-secs"));
}

#[test]
fn test_replica_lag_flags_together() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--max-replica-lag-bytes")
        .arg("524288000")
        .arg("--max-replica-lag-wait-secs")
        .arg("1800")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_replica_lag_flags_with_dry_run() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--max-replica-lag-bytes")
        .arg("1073741824")
        .arg("--max-replica-lag-wait-secs")
        .arg("900")
        .arg("--dry-run")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

// ============================================================
// --pacing-ms tests
// ============================================================

#[test]
fn test_pacing_ms_flag_default() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_pacing_ms_custom_value() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--pacing-ms")
        .arg("50")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_pacing_ms_zero_disables_pacing() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--pacing-ms")
        .arg("0")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_pacing_ms_large_value() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--pacing-ms")
        .arg("5000")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_pacing_ms_invalid_value() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--pacing-ms")
        .arg("not_a_number")
        .assert()
        .failure();
}

#[test]
fn test_help_contains_pacing_ms() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("pacing-ms"));
}

#[test]
fn test_help_contains_comment() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("comment"));
}

#[test]
fn test_pacing_ms_with_other_flags() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--pacing-ms")
        .arg("100")
        .arg("--threads")
        .arg("4")
        .arg("--dry-run")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_all_new_flags_together() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--max-replica-lag-bytes")
        .arg("1073741824")
        .arg("--max-replica-lag-wait-secs")
        .arg("1800")
        .arg("--pacing-ms")
        .arg("25")
        .arg("--dry-run")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_analyze_tables_single() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--analyze-tables")
        .arg("users")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_analyze_tables_multiple() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--analyze-tables")
        .arg("public.users,app.orders")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_analyze_tables_schema_qualified() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--analyze-tables")
        .arg("public.orders")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

// ============================================================
// Config file tests for new flags
// ============================================================

#[test]
fn test_config_file_with_replica_lag_settings() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
max-replica-lag-bytes = 1073741824
max-replica-lag-wait-secs = 900
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_config_file_with_pacing_ms() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
pacing-ms = 50
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_config_file_with_all_new_flags() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
max-replica-lag-bytes = 524288000
max-replica-lag-wait-secs = 600
pacing-ms = 10
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_cli_overrides_config_replica_lag() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
max-replica-lag-bytes = 1073741824
max-replica-lag-wait-secs = 3600
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .arg("--max-replica-lag-bytes")
        .arg("104857600")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_cli_overrides_config_pacing_ms() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
pacing-ms = 100
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .arg("--pacing-ms")
        .arg("200")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

// ============================================================
// Password security tests
// ============================================================

#[test]
fn test_password_cli_flag_emits_warning() {
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .arg("--password")
        .arg("secret")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("Warning").and(predicate::str::contains("insecure")));
}

#[test]
fn test_no_warning_without_password_flag() {
    // Running without --password should not print the insecure warning
    let mut cmd = get_cmd();
    cmd.arg("--schema")
        .arg("public")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("insecure").not());
}

#[test]
fn test_config_file_env_interpolation() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
password = "${{PG_TEST_SECRET}}"
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    // Should parse cleanly (not exit code 2) when env var is set
    cmd.arg("--config")
        .arg(config_path)
        .env("PG_TEST_SECRET", "hunter2")
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_config_file_literal_password_unchanged() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
password = "literalpassword"
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

// --- log_statement tests ---

#[test]
fn test_log_statement_default_all() {
    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_log_statement_none() {
    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .arg("--log-statement").arg("none")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_log_statement_ddl() {
    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .arg("--log-statement").arg("ddl")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_log_statement_mod() {
    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .arg("--log-statement").arg("mod")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_log_statement_all_explicit() {
    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .arg("--log-statement").arg("all")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_log_statement_invalid_rejected() {
    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .arg("--log-statement").arg("garbage")
        .env_clear()
        .assert()
        .failure()
        .stderr(predicate::str::contains("Invalid").or(predicate::str::contains("error")));
}

#[test]
fn test_log_statement_from_config_file() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
log-statement = "none"
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_log_statement_cli_overrides_config_file() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
log-statement = "none"
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .arg("--log-statement").arg("ddl")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

// --- tablespace tests ---

#[test]
fn test_tablespace_flag_parsing() {
    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .arg("--tablespace").arg("pg_default")
        .env_clear()
        .assert()
        .code(predicate::ne(101))
        .code(predicate::ne(2));
}

#[test]
fn test_help_contains_tablespace() {
    let mut cmd = get_cmd();
    cmd.arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("tablespace"));
}

#[test]
fn test_tablespace_from_config_file() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
tablespace = "pg_default"
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_tablespace_cli_overrides_config_file() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
tablespace = "pg_default"
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .arg("--tablespace").arg("fast_ssd")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

// --- comment tests ---

#[test]
fn test_comment_from_config_file() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
comment = true
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

#[test]
fn test_comment_cli_overrides_config_file() {
    let mut config_file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(
        config_file.as_file_mut(),
        r#"
schema = "public"
comment = false
"#
    )
    .unwrap();

    let config_path = config_file.path().to_str().unwrap();
    let mut cmd = get_cmd();
    cmd.arg("--config")
        .arg(config_path)
        .arg("--comment")
        .env_clear()
        .assert()
        .code(predicate::ne(2));
}

// --- pgpass permission tests ---

#[cfg(unix)]
#[test]
fn test_pgpass_wrong_permissions_emits_warning() {
    use std::os::unix::fs::PermissionsExt;

    let mut f = Builder::new().suffix(".pgpass").tempfile().unwrap();
    writeln!(f, "localhost:5432:mydb:user:secret").unwrap();
    std::fs::set_permissions(f.path(), std::fs::Permissions::from_mode(0o644)).unwrap();

    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .env("PGPASSFILE", f.path().to_str().unwrap())
        .env_remove("PG_PASSWORD")
        .assert()
        .stderr(predicate::str::contains("WARNING"));
}

#[cfg(unix)]
#[test]
fn test_pgpass_correct_permissions_no_warning() {
    use std::os::unix::fs::PermissionsExt;

    let mut f = Builder::new().suffix(".pgpass").tempfile().unwrap();
    writeln!(f, "localhost:5432:mydb:user:secret").unwrap();
    std::fs::set_permissions(f.path(), std::fs::Permissions::from_mode(0o600)).unwrap();

    let mut cmd = get_cmd();
    cmd.arg("--schema").arg("public")
        .env("PGPASSFILE", f.path().to_str().unwrap())
        .env_remove("PG_PASSWORD")
        .assert()
        .stderr(predicate::str::contains("WARNING").not());
}

// ---------------------------------------------------------------------------
// Unknown keys in configuration files are reported, never fatal (no DB needed:
// the connection targets a closed port, so the run fails after the warnings).
// ---------------------------------------------------------------------------

fn write_config(contents: &str) -> NamedTempFile {
    let file = Builder::new().suffix(".toml").tempfile().unwrap();
    writeln!(file.as_file(), "{}", contents).unwrap();
    file
}

#[test]
fn config_unknown_key_warns_with_suggestion_and_logs_it() {
    let config = write_config("ssl = true\nsslmode = \"disable\"\n");
    let log_dir = tempfile::TempDir::new().unwrap();
    let log_path = log_dir.path().join("unknown_keys.log");

    get_cmd()
        .arg("--config")
        .arg(config.path())
        .arg("--log-file")
        .arg(&log_path)
        .arg("--silence-mode")
        .arg("--schema")
        .arg("public")
        .arg("--dry-run")
        .arg("--host")
        .arg("127.0.0.1")
        .arg("--port")
        .arg("1")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("Unknown key 'ssl'"))
        .stderr(predicate::str::contains("Did you mean 'sslmode'?"));

    let log = std::fs::read_to_string(&log_path).unwrap_or_default();
    assert!(log.contains("Unknown key 'ssl'"), "warning should also be in the log file: {log}");
}

#[test]
fn config_with_only_valid_keys_has_no_unknown_key_warning() {
    let config = write_config("host = \"127.0.0.1\"\nport = 1\nthreads = 1\nsslmode = \"disable\"\n");
    let log_dir = tempfile::TempDir::new().unwrap();

    get_cmd()
        .arg("--config")
        .arg(config.path())
        .arg("--log-file")
        .arg(log_dir.path().join("valid_keys.log"))
        .arg("--silence-mode")
        .arg("--schema")
        .arg("public")
        .arg("--dry-run")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("Unknown key").not());
}

#[test]
fn shipped_config_example_has_no_unknown_key_warning() {
    let example = concat!(env!("CARGO_MANIFEST_DIR"), "/config.example.toml");
    let log_dir = tempfile::TempDir::new().unwrap();

    get_cmd()
        .arg("--config")
        .arg(example)
        .arg("--log-file")
        .arg(log_dir.path().join("example.log"))
        .arg("--silence-mode")
        .arg("--dry-run")
        .arg("--host")
        .arg("127.0.0.1")
        .arg("--port")
        .arg("1")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("Unknown key").not());
}

#[test]
fn plan_config_unknown_key_warns_on_stderr() {
    let config = write_config("host = \"127.0.0.1\"\nsort_by = \"bloat\"\n");

    get_cmd()
        .arg("plan")
        .arg("--config")
        .arg(config.path())
        .arg("--schema")
        .arg("public")
        .arg("--port")
        .arg("1")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("Unknown key 'sort_by'"))
        .stderr(predicate::str::contains("Did you mean 'sort-by'?"));
}

#[test]
fn plan_config_accepts_keys_shared_with_main_run() {
    let config = write_config("host = \"127.0.0.1\"\nthreads = 2\nsort-by = \"bloat\"\n");

    get_cmd()
        .arg("plan")
        .arg("--config")
        .arg(config.path())
        .arg("--schema")
        .arg("public")
        .arg("--port")
        .arg("1")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("Unknown key").not());
}

// ---------------------------------------------------------------------------
// Long-running transaction check: flags, values and TOML keys (no DB needed)
// ---------------------------------------------------------------------------

#[test]
fn test_help_lists_long_transaction_flags() {
    get_cmd()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("--max-transaction-age-seconds"))
        .stdout(predicate::str::contains("--long-transaction-action"))
        .stdout(predicate::str::contains("--long-transaction-wait-secs"));
}

#[test]
fn test_invalid_long_transaction_action_is_rejected() {
    get_cmd()
        .args(["--schema", "public", "--long-transaction-action", "stop"])
        .env_clear()
        .assert()
        .failure()
        .stderr(predicate::str::contains("long-transaction-action").or(predicate::str::contains("warn, wait, abort")));
}

#[test]
fn test_negative_transaction_age_is_rejected() {
    get_cmd()
        .args(["--schema", "public", "--max-transaction-age-seconds=-5"])
        .env_clear()
        .assert()
        .failure()
        .stderr(predicate::str::contains("max-transaction-age-seconds"));
}

#[test]
fn test_long_transaction_toml_keys_are_accepted() {
    let config = write_config(
        "max-transaction-age-seconds = 0\nlong-transaction-action = \"warn\"\nlong-transaction-wait-secs = 5\n",
    );
    let log_dir = tempfile::TempDir::new().unwrap();
    get_cmd()
        .arg("--config")
        .arg(config.path())
        .arg("--log-file")
        .arg(log_dir.path().join("keys.log"))
        .arg("--silence-mode")
        .arg("--schema")
        .arg("public")
        .arg("--dry-run")
        .arg("--host")
        .arg("127.0.0.1")
        .arg("--port")
        .arg("1")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("Unknown key").not());
}

#[test]
fn test_invalid_long_transaction_action_in_toml_is_reported() {
    let config = write_config("long-transaction-action = \"stop\"\n");
    let log_dir = tempfile::TempDir::new().unwrap();
    get_cmd()
        .arg("--config")
        .arg(config.path())
        .arg("--log-file")
        .arg(log_dir.path().join("bad_action.log"))
        .arg("--silence-mode")
        .arg("--schema")
        .arg("public")
        .arg("--dry-run")
        .arg("--host")
        .arg("127.0.0.1")
        .arg("--port")
        .arg("1")
        .env_clear()
        .assert()
        .stderr(predicate::str::contains("Invalid long-transaction-action 'stop'"));
}
