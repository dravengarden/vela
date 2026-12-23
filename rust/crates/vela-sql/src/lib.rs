//! Read-only SQL over the local store, with `DataFusion` as the engine. Tables
//! read the files of the store as they are asked; nothing is copied to disk.

mod deadline;
mod engine;
mod history;
mod late;
mod metrics;
mod state;
mod stats;
mod streams;
mod syntax;
#[cfg(test)]
mod tests;
mod views;

pub use engine::execute_sql;
pub use history::{history_ddl, history_table};
pub use views::schema_ddl;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::time::Duration;
use vela_compute::Pacer;
use vela_core::Coverage;
use vela_core::protocol::OutputEncoding;

/// Parameters for executing one read-only SQL query against local Vela storage.
pub struct SqlRequest {
    pub sql: String,
    pub data_dir: Option<PathBuf>,
    pub log_dirs: Vec<PathBuf>,
    pub trace_dirs: Vec<PathBuf>,
    pub from_ms: Option<u64>,
    pub to_ms: Option<u64>,
    pub max_rows: usize,
    pub max_bytes: usize,
    pub deadline: Duration,
    pub encoding: OutputEncoding,
    pub force_redact: bool,
    pub pace: Pacer,
}

/// Structured result returned by [`execute_sql`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlOutput {
    pub columns: Vec<String>,
    pub rows: Vec<Value>,
    pub encoding: OutputEncoding,
    pub coverage: Coverage,
    pub truncated: bool,
    pub reasons: Vec<String>,
    pub sources_tried: Vec<String>,
}

impl SqlOutput {
    /// Convert into the `ResultV1.data` JSON shape matching `encoding`.
    #[must_use]
    pub fn into_protocol_data(self) -> Value {
        match self.encoding {
            OutputEncoding::Rows => serde_json::json!({
                "cols": self.columns,
                "rows": self.rows,
            }),
            OutputEncoding::Objects => serde_json::json!({
                "columns": self.columns,
                "rows": self.rows,
            }),
        }
    }
}
