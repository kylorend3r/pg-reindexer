// Library crate for pg-reindexer
// This allows integration tests to access the modules

pub mod apply;
pub mod checks;
pub mod config;
pub mod connection;
pub mod credentials;
pub mod drift;
pub mod index_operations;
pub mod logging;
pub mod memory_table;
pub mod orchestrator;
pub mod queries;
pub mod save;
pub mod schema;
pub mod state;
pub mod types;
pub mod pipeline;
pub mod plan;
pub mod plan_file;
pub mod validation;

