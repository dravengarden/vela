//! Native read-only embedded `SQLite` virtual-table query engine over local Vela
//! streams (`logs`, `spans`, `annotations`) and raw metrics (`metric_series`, `metrics`).

mod sandbox;
mod vtab_logs;
mod vtab_metrics;

use anyhow::{Context as _, Result, bail};
use rusqlite::types::ValueRef;
use rusqlite::vtab::Module;
use rusqlite::{Connection, ErrorCode};
use sandbox::{SandboxGuard, harden_connection, register_regexp, validate_single_statement};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use vela_compute::Pacer;
use vela_core::Coverage;
use vela_core::protocol::OutputEncoding;
use vela_fs::raw::PinnedSnapshot;
use vtab_logs::{LogsVTab, SpansVTab};
use vtab_metrics::{MetricSeriesVTab, MetricsVTab};

static LOGS_MODULE: Module<LogsVTab> = Module::eponymous_only_module();
static SPANS_MODULE: Module<SpansVTab> = Module::eponymous_only_module();
static METRIC_SERIES_MODULE: Module<MetricSeriesVTab> = Module::eponymous_only_module();
static METRICS_MODULE: Module<MetricsVTab> = Module::eponymous_only_module();

const ANNOTATIONS_VIEW_SQL: &str = r#"
CREATE TEMP VIEW annotations AS
SELECT
    ts_ms,
    received_ns,
    service,
    json_extract(attributes, '$."gen_ai.evaluation.name"') AS name,
    CAST(json_extract(attributes, '$."gen_ai.evaluation.score.value"') AS REAL) AS score_value,
    json_extract(attributes, '$."gen_ai.evaluation.score.label"') AS score_label,
    json_extract(attributes, '$."gen_ai.evaluation.explanation"') AS explanation,
    trace_id,
    span_id,
    vela_key,
    attributes,
    resource
FROM logs
WHERE event_name = 'gen_ai.evaluation.result';
"#;

/// Human- and AI-readable schema documentation returned by `vela sql --schema`.
#[must_use]
pub const fn schema_ddl() -> &'static str {
    r#"-- Vela read-only SQL virtual tables (SQLite 3 + JSON1 + window functions + REGEXP)

CREATE VIRTUAL TABLE logs (
    ts_ms        INTEGER, -- effective event timestamp (epoch ms)
    received_ns  INTEGER, -- collector receipt timestamp (epoch ns)
    service      TEXT,    -- OTLP resource service.name
    level        TEXT,    -- trace | debug | info | warning | error | critical
    event_name   TEXT,    -- OTLP event_name (e.g. gen_ai.evaluation.result)
    trace_id     TEXT,
    span_id      TEXT,
    body         TEXT,    -- log body (string or JSON)
    attributes   TEXT,    -- JSON object; query via json_extract(attributes, '$."a.b"')
    resource     TEXT,    -- JSON object of OTLP resource attributes
    scope        TEXT,    -- JSON object {name, version, attributes}
    vela_key     TEXT     -- attributes['vela.key'] if present (latest-wins deduplicated)
);

CREATE VIRTUAL TABLE spans (
    ts_ms          INTEGER, -- span start timestamp (epoch ms)
    end_ms         INTEGER, -- span end timestamp (epoch ms)
    duration_ms    REAL,    -- span duration in milliseconds
    received_ns    INTEGER, -- collector receipt timestamp (epoch ns)
    service        TEXT,
    name           TEXT,    -- span name
    kind           TEXT,    -- internal | server | client | producer | consumer
    status         TEXT,    -- unset | ok | error
    trace_id       TEXT,
    span_id        TEXT,
    parent_span_id TEXT,
    attributes     TEXT,    -- JSON object (includes otel.span metadata)
    resource       TEXT,    -- JSON object of OTLP resource attributes
    scope          TEXT,    -- JSON object {name, version, attributes}
    vela_key       TEXT
);

CREATE TEMP VIEW annotations AS
SELECT
    ts_ms,
    received_ns,
    service,
    json_extract(attributes, '$."gen_ai.evaluation.name"') AS name,
    CAST(json_extract(attributes, '$."gen_ai.evaluation.score.value"') AS REAL) AS score_value,
    json_extract(attributes, '$."gen_ai.evaluation.score.label"') AS score_label,
    json_extract(attributes, '$."gen_ai.evaluation.explanation"') AS explanation,
    trace_id,
    span_id,
    vela_key,
    attributes,
    resource
FROM logs
WHERE event_name = 'gen_ai.evaluation.result';

CREATE VIRTUAL TABLE metric_series (
    series_id    INTEGER, -- deterministic 1-based id within this query snapshot
    service      TEXT,
    name         TEXT,    -- metric name
    kind         TEXT,    -- gauge | sum | histogram | exp_histogram
    temporality  TEXT,    -- delta | cumulative | NULL
    monotonic    INTEGER, -- 1 | 0 | NULL (sum only)
    unit         TEXT,
    labels       TEXT,    -- JSON object of datapoint attributes
    resource     TEXT,    -- JSON object of OTLP resource attributes
    scope        TEXT     -- JSON object {name, version, attributes}
);

CREATE VIRTUAL TABLE metrics (
    ts_ms        INTEGER, -- sample timestamp (epoch ms)
    start_ms     INTEGER, -- sample start timestamp (epoch ms)
    received_ns  INTEGER, -- receipt timestamp (epoch ns)
    series_id    INTEGER, -- joins metric_series.series_id
    service      TEXT,
    name         TEXT,
    kind         TEXT,    -- gauge | sum | histogram | exp_histogram
    value        REAL,    -- numeric value (gauge/sum; NULL for histograms/stale)
    value_int    INTEGER, -- exact i64 when integer-typed
    hist_count   INTEGER, -- histogram observation count
    hist_sum     REAL,    -- histogram observation sum
    hist_json    TEXT,    -- full explicit/exponential histogram JSON
    flags        INTEGER  -- OTLP datapoint flags
);

-- Functions: standard SQLite + json_extract/json_each/json_tree + REGEXP (linear-time Rust regex)
"#
}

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

#[derive(Default)]
struct SqlCoverageState {
    sources_tried: BTreeSet<String>,
    any_answered: bool,
    any_partial: bool,
    any_unavailable: bool,
    reasons: Vec<String>,
}

pub(crate) struct SqlState {
    pub data_dir: Option<PathBuf>,
    pub store_exists: bool,
    pub log_dirs: Vec<PathBuf>,
    pub trace_dirs: Vec<PathBuf>,
    pub log_discovery_error: Option<String>,
    pub trace_discovery_error: Option<String>,
    pub default_from_ms: Option<u64>,
    pub default_to_ms: Option<u64>,
    pub force_redact: bool,
    pub pace: Arc<Pacer>,
    guard: Arc<SandboxGuard>,
    coverage: Mutex<SqlCoverageState>,
    metrics_snapshot: OnceLock<PinnedSnapshot>,
}

impl SqlState {
    pub(crate) fn note_source_tried(&self, source: &str) {
        self.coverage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sources_tried
            .insert(source.to_owned());
    }

    pub(crate) fn note_answered(&self) {
        self.coverage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .any_answered = true;
    }

    pub(crate) fn note_partial(&self, reasons: Vec<String>) {
        let mut g = self
            .coverage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.any_partial = true;
        for r in reasons {
            if !g.reasons.iter().any(|prev| prev == &r) {
                g.reasons.push(r);
            }
        }
    }

    pub(crate) fn note_unavailable(&self, reason: String) {
        let mut g = self
            .coverage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.any_unavailable = true;
        if !reason.is_empty() && !g.reasons.iter().any(|prev| prev == &reason) {
            g.reasons.push(reason);
        }
    }

    pub(crate) fn metrics_snapshot(&self) -> &PinnedSnapshot {
        self.metrics_snapshot.get_or_init(|| {
            let snap = match &self.data_dir {
                Some(dir) => PinnedSnapshot::open(dir, &self.pace),
                None => PinnedSnapshot::open(Path::new("/nonexistent-vela-metrics"), &self.pace),
            };
            self.guard
                .rust_mem_bytes
                .fetch_add(snap.memory_bytes(), Ordering::AcqRel);
            snap
        })
    }
}

fn discover_subdirs_checked(root: &Path) -> Result<Vec<PathBuf>, String> {
    let entries = std::fs::read_dir(root)
        .map_err(|err| format!("cannot read `{}`: {err}", root.display()))?;
    let mut dirs = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|err| format!("cannot read `{}`: {err}", root.display()))?;
        if entry.file_type().ok().is_some_and(|ft| ft.is_dir()) {
            dirs.push(entry.path());
        }
    }
    dirs.sort();
    Ok(dirs)
}

struct ResolvedDirs {
    log_dirs: Vec<PathBuf>,
    trace_dirs: Vec<PathBuf>,
    log_error: Option<String>,
    trace_error: Option<String>,
    store_exists: bool,
}

fn resolve_dirs(
    data_dir: Option<&Path>,
    explicit_logs: &[PathBuf],
    explicit_traces: &[PathBuf],
) -> ResolvedDirs {
    let mut log_dirs = explicit_logs.to_vec();
    let mut trace_dirs = explicit_traces.to_vec();
    let mut log_error = None;
    let mut trace_error = None;
    let mut store_exists = !log_dirs.is_empty() || !trace_dirs.is_empty();

    if let Some(root) = data_dir {
        match std::fs::read_dir(root) {
            Ok(_) => {
                store_exists = true;
                if log_dirs.is_empty() {
                    let logs_root = root.join("logs");
                    match std::fs::metadata(&logs_root) {
                        Ok(m) if m.is_dir() => match discover_subdirs_checked(&logs_root) {
                            Ok(found) => log_dirs = found,
                            Err(err) => log_error = Some(err),
                        },
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            if root.join("policy.json").is_file() {
                                log_dirs.push(root.to_path_buf());
                            }
                        }
                        Err(e) => {
                            log_error =
                                Some(format!("cannot access `{}`: {e}", logs_root.display()));
                        }
                    }
                }
                if trace_dirs.is_empty() {
                    let traces_root = root.join("traces");
                    match std::fs::metadata(&traces_root) {
                        Ok(m) if m.is_dir() => match discover_subdirs_checked(&traces_root) {
                            Ok(found) => trace_dirs = found,
                            Err(err) => trace_error = Some(err),
                        },
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            trace_error =
                                Some(format!("cannot access `{}`: {e}", traces_root.display()));
                        }
                    }
                }
            }
            Err(e) => {
                let msg = format!("cannot access `{}`: {e}", root.display());
                if log_dirs.is_empty() {
                    log_error = Some(msg.clone());
                }
                if trace_dirs.is_empty() {
                    trace_error = Some(msg);
                }
            }
        }
    }
    log_dirs.sort();
    log_dirs.dedup();
    trace_dirs.sort();
    trace_dirs.dedup();
    ResolvedDirs {
        log_dirs,
        trace_dirs,
        log_error,
        trace_error,
        store_exists,
    }
}

fn sqlite_val_to_json(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Number(Number::from(i)),
        ValueRef::Real(f) => Number::from_f64(f).map_or(Value::Null, Value::Number),
        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => {
            Value::String(String::from_utf8_lossy(bytes).into_owned())
        }
    }
}

/// Execute one read-only SQL query against local Vela storage.
pub fn execute_sql(req: SqlRequest) -> Result<SqlOutput> {
    let sql = validate_single_statement(&req.sql)?;
    let resolved = resolve_dirs(req.data_dir.as_deref(), &req.log_dirs, &req.trace_dirs);

    let max_memory_bytes = req.pace.limits.max_memory_bytes.max(16 << 20);
    let pace = Arc::new(req.pace);
    let guard = Arc::new(SandboxGuard::new());
    let state = Arc::new(SqlState {
        data_dir: req.data_dir,
        store_exists: resolved.store_exists,
        log_dirs: resolved.log_dirs,
        trace_dirs: resolved.trace_dirs,
        log_discovery_error: resolved.log_error,
        trace_discovery_error: resolved.trace_error,
        default_from_ms: req.from_ms,
        default_to_ms: req.to_ms,
        force_redact: req.force_redact,
        pace: Arc::clone(&pace),
        guard: Arc::clone(&guard),
        coverage: Mutex::new(SqlCoverageState::default()),
        metrics_snapshot: OnceLock::new(),
    });

    let mut conn = Connection::open_in_memory().context("open in-memory SQLite engine")?;
    // Configure memory-only temp store BEFORE installing the read-only authorizer.
    conn.execute_batch("PRAGMA temp_store = MEMORY;")
        .context("set SQLite temp_store=MEMORY")?;

    conn.create_module("logs", &LOGS_MODULE, Some(Arc::clone(&state)))
        .context("register logs virtual table")?;
    conn.create_module("spans", &SPANS_MODULE, Some(Arc::clone(&state)))
        .context("register spans virtual table")?;
    conn.create_module(
        "metric_series",
        &METRIC_SERIES_MODULE,
        Some(Arc::clone(&state)),
    )
    .context("register metric_series virtual table")?;
    conn.create_module("metrics", &METRICS_MODULE, Some(Arc::clone(&state)))
        .context("register metrics virtual table")?;

    conn.execute_batch(ANNOTATIONS_VIEW_SQL)
        .context("create annotations view")?;
    register_regexp(&conn).context("register regexp function")?;

    harden_connection(
        &mut conn,
        Arc::clone(&pace),
        req.deadline,
        max_memory_bytes,
        Arc::clone(&guard),
    )?;

    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| anyhow::anyhow!("SQL error: {e}"))?;
    if !stmt.readonly() {
        bail!("only read-only SELECT statements are permitted");
    }

    let columns: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    if req.encoding == OutputEncoding::Objects {
        let mut seen = HashSet::with_capacity(columns.len());
        for col in &columns {
            if !seen.insert(col.as_str()) {
                bail!(
                    "duplicate column name `{col}` in encoding='objects'; alias columns with AS or use encoding='rows'"
                );
            }
        }
    }

    let max_rows = req.max_rows.max(1);
    let max_bytes = req.max_bytes.max(256);
    let mut rows: Vec<Value> = Vec::new();
    let mut used_bytes: usize = 64 + columns.iter().map(|c| c.len() + 4).sum::<usize>();
    let mut truncated = false;

    let mut query_rows = stmt
        .query([])
        .map_err(|e| anyhow::anyhow!("SQL execution error: {e}"))?;

    loop {
        match query_rows.next() {
            Ok(Some(row)) => {
                if rows.len() >= max_rows {
                    truncated = true;
                    break;
                }
                let encoded_row = match req.encoding {
                    OutputEncoding::Rows => {
                        let mut arr = Vec::with_capacity(columns.len());
                        for i in 0..columns.len() {
                            let val = row.get_ref(i).map_or(Value::Null, sqlite_val_to_json);
                            arr.push(val);
                        }
                        Value::Array(arr)
                    }
                    OutputEncoding::Objects => {
                        let mut obj = Map::with_capacity(columns.len());
                        for (i, col) in columns.iter().enumerate() {
                            let val = row.get_ref(i).map_or(Value::Null, sqlite_val_to_json);
                            obj.insert(col.clone(), val);
                        }
                        Value::Object(obj)
                    }
                };
                let row_bytes = serde_json::to_string(&encoded_row).map_or(0, |s| s.len() + 2);
                if used_bytes.saturating_add(row_bytes) > max_bytes && !rows.is_empty() {
                    truncated = true;
                    break;
                }
                used_bytes = used_bytes.saturating_add(row_bytes);
                guard.rust_mem_bytes.fetch_add(row_bytes, Ordering::AcqRel);
                rows.push(encoded_row);
            }
            Ok(None) => break,
            Err(rusqlite::Error::SqliteFailure(err, _))
                if err.code == ErrorCode::OperationInterrupted =>
            {
                if guard.memory_exceeded.load(Ordering::Acquire) {
                    bail!("SQL query exceeded memory limit ({max_memory_bytes} bytes)");
                }
                if guard.timed_out.load(Ordering::Acquire) || pace.expired() {
                    truncated = true;
                    state.note_partial(vec![vela_compute::EXHAUSTED.into()]);
                    break;
                }
                bail!("SQL query interrupted");
            }
            Err(e) => bail!("SQL execution error: {e}"),
        }
    }
    // Drop cursor & statement BEFORE inspecting final coverage so producer threads finish!
    drop(query_rows);
    drop(stmt);
    drop(conn);

    let cov_state = state
        .coverage
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut reasons = cov_state.reasons.clone();
    if (guard.timed_out.load(Ordering::Acquire) || pace.expired())
        && !reasons.iter().any(|r| r == vela_compute::EXHAUSTED)
    {
        reasons.push(vela_compute::EXHAUSTED.into());
    }
    let coverage = if cov_state.sources_tried.is_empty() {
        if reasons.is_empty() {
            Coverage::Complete
        } else {
            Coverage::Partial
        }
    } else if !cov_state.any_answered && cov_state.any_unavailable {
        Coverage::Unavailable
    } else if cov_state.any_partial || cov_state.any_unavailable || !reasons.is_empty() {
        Coverage::Partial
    } else {
        Coverage::Complete
    };

    Ok(SqlOutput {
        columns,
        rows,
        encoding: req.encoding,
        coverage,
        truncated,
        reasons,
        sources_tried: cov_state.sources_tried.iter().cloned().collect(),
    })
}

#[cfg(test)]
mod tests;
