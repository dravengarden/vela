//! Read-only `SQLite` virtual tables for Vela log streams (`logs`) and trace
//! span streams (`spans`), with conservative `xBestIndex` pushdown, `vela.key`
//! deduplication, pre-SQLite scrubbing, and bounded streaming cursors.

use crate::SqlState;
use rusqlite::vtab::{
    Context, Filters, IndexConstraintOp, IndexInfo, VTab, VTabConfig, VTabConnection, VTabCursor,
    sqlite3_vtab, sqlite3_vtab_cursor,
};
use rusqlite::{Error, Result};
use serde_json::Value;
use std::borrow::Cow;
use std::ffi::{CStr, c_int};
use std::marker::PhantomData;
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use vela_core::{Definition, Filter, LogRecord, QuerySpec, Severity};

/// Maximum rows buffered per channel chunk between stream reader and `SQLite` cursor.
const CHANNEL_BATCH_ROWS: usize = 64;

/// Maximum batches buffered in flight per open cursor.
const CHANNEL_CAPACITY: usize = 2;

const LOGS_SCHEMA: &CStr = c"CREATE TABLE x(
    ts_ms INTEGER,
    received_ns INTEGER,
    service TEXT,
    level TEXT,
    event_name TEXT,
    trace_id TEXT,
    span_id TEXT,
    body TEXT,
    attributes TEXT,
    resource TEXT,
    scope TEXT,
    vela_key TEXT
)";

const SPANS_SCHEMA: &CStr = c"CREATE TABLE x(
    ts_ms INTEGER,
    end_ms INTEGER,
    duration_ms REAL,
    received_ns INTEGER,
    service TEXT,
    name TEXT,
    kind TEXT,
    status TEXT,
    trace_id TEXT,
    span_id TEXT,
    parent_span_id TEXT,
    attributes TEXT,
    resource TEXT,
    scope TEXT,
    vela_key TEXT
)";

// Column indices for `logs`
const LOG_COL_TS_MS: c_int = 0;
const LOG_COL_SERVICE: c_int = 2;
const LOG_COL_LEVEL: c_int = 3;
const LOG_COL_EVENT_NAME: c_int = 4;
const LOG_COL_TRACE_ID: c_int = 5;

// Column indices for `spans`
const SPAN_COL_TS_MS: c_int = 0;
const SPAN_COL_SERVICE: c_int = 4;
const SPAN_COL_TRACE_ID: c_int = 8;

/// Pre-scrubbed row materialized right before crossing the `SQLite` boundary.
pub(crate) struct LogSqlRow {
    ts_ms: i64,
    received_ns: i64,
    service: String,
    level: String,
    event_name: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    body: Option<String>,
    attributes: String,
    resource: String,
    scope: String,
    vela_key: Option<String>,
}

pub(crate) struct SpanSqlRow {
    ts_ms: i64,
    end_ms: i64,
    duration_ms: f64,
    received_ns: i64,
    service: String,
    name: String,
    kind: Option<String>,
    status: String,
    trace_id: Option<String>,
    span_id: Option<String>,
    parent_span_id: Option<String>,
    attributes: String,
    resource: String,
    scope: String,
    vela_key: Option<String>,
}

fn scrub_and_prepare<'a>(
    rec: &'a LogRecord,
    def: Option<&'a Definition>,
    force_redact: bool,
) -> (Cow<'a, LogRecord>, Option<Cow<'a, Definition>>) {
    if !force_redact {
        return (Cow::Borrowed(rec), def.map(Cow::Borrowed));
    }
    let mut rec_owned = rec.clone();
    vela_core::diagnostics::scrub_record(&mut rec_owned);
    let mut def_owned = def.cloned();
    if let Some(changes) = def_owned
        .as_mut()
        .and_then(vela_core::diagnostics::scrub_definition)
    {
        changes.attach(&mut rec_owned);
    }
    (Cow::Owned(rec_owned), def_owned.map(Cow::Owned))
}

fn def_json_parts(def: Option<&Definition>) -> (String, String, String) {
    let Some(def) = def else {
        return ("unknown".into(), "{}".into(), "{}".into());
    };
    let service = def.row_service().to_owned();
    let resource = def
        .resource
        .as_ref()
        .map(|r| {
            r.get("attributes")
                .and_then(Value::as_object)
                .map_or_else(|| serde_json::to_string(r), serde_json::to_string)
        })
        .and_then(std::result::Result::ok)
        .unwrap_or_else(|| "{}".into());
    let scope = def
        .scope
        .as_ref()
        .and_then(|s| serde_json::to_string(s).ok())
        .unwrap_or_else(|| "{}".into());
    (service, resource, scope)
}

fn severity_str(num: Option<u8>, text: Option<&str>) -> &'static str {
    match num {
        Some(1..=4) => "trace",
        Some(5..=8) => "debug",
        Some(9..=12) => "info",
        Some(13..=16) => "warning",
        Some(17..=20) => "error",
        Some(21..=u8::MAX) => "critical",
        _ => text
            .and_then(Severity::parse)
            .map_or("info", Severity::as_str),
    }
}

fn to_log_sql_row(rec: &LogRecord, def: Option<&Definition>, force_redact: bool) -> LogSqlRow {
    let (rec, def) = scrub_and_prepare(rec, def, force_redact);
    let def_ref = def.as_deref();
    let ts_ms = (rec.effective_unix_nano() / 1_000_000).cast_signed();
    let received_ns = rec.received_unix_nano.cast_signed();
    let level = severity_str(rec.severity_number, rec.severity_text.as_deref()).to_owned();
    let (service, resource, scope) = def_json_parts(def_ref);
    let body = rec.body.as_ref().map(|v| match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    });
    let attributes = serde_json::to_string(&rec.attributes).unwrap_or_else(|_| "{}".into());
    let vela_key = vela_core::extract_vela_key_map(&rec.attributes).map(str::to_owned);
    LogSqlRow {
        ts_ms,
        received_ns,
        service,
        level,
        event_name: rec.event_name.clone(),
        trace_id: rec.trace_id.clone(),
        span_id: rec.span_id.clone(),
        body,
        attributes,
        resource,
        scope,
        vela_key,
    }
}

fn to_span_sql_row(rec: &LogRecord, def: Option<&Definition>, force_redact: bool) -> SpanSqlRow {
    let (rec, def) = scrub_and_prepare(rec, def, force_redact);
    let def_ref = def.as_deref();
    let ts_ms = (rec.effective_unix_nano() / 1_000_000).cast_signed();
    let received_ns = rec.received_unix_nano.cast_signed();
    let (service, resource, scope) = def_json_parts(def_ref);
    let meta = rec.attributes.get("otel.span");
    let name = rec
        .body
        .as_ref()
        .map(|v| match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        })
        .or_else(|| {
            meta.and_then(|m| m.get("name"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_default();
    let duration_ms = meta
        .and_then(|m| m.get("duration_ms"))
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let end_ms = meta
        .and_then(|m| m.get("end_ms"))
        .and_then(Value::as_i64)
        .or_else(|| {
            meta.and_then(|m| m.get("end_unix_nano")).and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
                    .map(|ns| (ns / 1_000_000).cast_signed())
            })
        })
        .unwrap_or_else(|| ts_ms.saturating_add(duration_ms.round() as i64));
    let kind = meta.and_then(|m| m.get("kind")).and_then(|v| {
        v.as_str().map(str::to_owned).or_else(|| match v.as_i64() {
            Some(1) => Some("internal".into()),
            Some(2) => Some("server".into()),
            Some(3) => Some("client".into()),
            Some(4) => Some("producer".into()),
            Some(5) => Some("consumer".into()),
            _ => None,
        })
    });
    let status = meta
        .and_then(|m| m.get("status"))
        .and_then(|v| {
            v.as_str().or_else(|| match v.as_i64() {
                Some(1) => Some("ok"),
                Some(2) => Some("error"),
                _ => Some("unset"),
            })
        })
        .unwrap_or("unset")
        .to_owned();
    let parent_span_id = meta
        .and_then(|m| m.get("parent_id"))
        .or_else(|| rec.attributes.get("parent_id"))
        .or_else(|| rec.attributes.get("span.parent_id"))
        .or_else(|| rec.attributes.get("parent_span_id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let attributes = serde_json::to_string(&rec.attributes).unwrap_or_else(|_| "{}".into());
    let vela_key = vela_core::extract_vela_key_map(&rec.attributes).map(str::to_owned);
    SpanSqlRow {
        ts_ms,
        end_ms,
        duration_ms,
        received_ns,
        service,
        name,
        kind,
        status,
        trace_id: rec.trace_id.clone(),
        span_id: rec.span_id.clone(),
        parent_span_id,
        attributes,
        resource,
        scope,
        vela_key,
    }
}

/// Encode pushdown constraint tags into `idx_str` while keeping `omit = false` on every
/// constraint so `SQLite` always evaluates exact residual SQL predicates.
fn plan_stream_index(info: &mut IndexInfo, is_spans: bool) -> Result<bool> {
    let mut plan = String::new();
    let mut argv = 1_i32;
    let mut cost = 100_000.0_f64;

    for (constraint, mut usage) in info.constraints_and_usages() {
        if !constraint.is_usable() {
            continue;
        }
        let col = constraint.column();
        let op = constraint.operator();
        let tag = match (is_spans, col, op) {
            (_, c, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ)
                if c == if is_spans {
                    SPAN_COL_TS_MS
                } else {
                    LOG_COL_TS_MS
                } =>
            {
                cost *= 0.1;
                Some("t=")
            }
            (_, c, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_GE)
                if c == if is_spans {
                    SPAN_COL_TS_MS
                } else {
                    LOG_COL_TS_MS
                } =>
            {
                cost *= 0.5;
                Some("t>=")
            }
            (_, c, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_GT)
                if c == if is_spans {
                    SPAN_COL_TS_MS
                } else {
                    LOG_COL_TS_MS
                } =>
            {
                cost *= 0.5;
                Some("t>")
            }
            (_, c, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_LE)
                if c == if is_spans {
                    SPAN_COL_TS_MS
                } else {
                    LOG_COL_TS_MS
                } =>
            {
                cost *= 0.5;
                Some("t<=")
            }
            (_, c, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_LT)
                if c == if is_spans {
                    SPAN_COL_TS_MS
                } else {
                    LOG_COL_TS_MS
                } =>
            {
                cost *= 0.5;
                Some("t<")
            }
            (false, LOG_COL_SERVICE, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ)
            | (true, SPAN_COL_SERVICE, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ) => {
                cost *= 0.2;
                Some("s=")
            }
            (false, LOG_COL_LEVEL, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ) => {
                cost *= 0.5;
                Some("l=")
            }
            (false, LOG_COL_EVENT_NAME, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ) => {
                cost *= 0.2;
                Some("e=")
            }
            (false, LOG_COL_TRACE_ID, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ)
            | (true, SPAN_COL_TRACE_ID, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ) => {
                cost *= 0.05;
                Some("r=")
            }
            _ => None,
        };
        if let Some(tag) = tag {
            if !plan.is_empty() {
                plan.push(',');
            }
            plan.push_str(tag);
            usage.set_argv_index(argv);
            // Conservative pushdown: SQLite always checks the exact SQL predicate.
            usage.set_omit(false);
            argv += 1;
        }
    }

    info.set_idx_str(&plan)?;
    info.set_estimated_cost(cost);
    info.set_estimated_rows((cost as i64).max(10));
    Ok(true)
}

#[derive(Default)]
struct PushedStreamFilter {
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    service: Option<String>,
    min_level: Option<Severity>,
    event_name: Option<String>,
    trace_id: Option<String>,
    impossible: bool,
}

fn parse_stream_filter(
    idx_str: Option<&CStr>,
    args: &Filters<'_>,
    default_from: Option<u64>,
    default_to: Option<u64>,
) -> PushedStreamFilter {
    let mut f = PushedStreamFilter {
        from_ms: default_from,
        to_ms: default_to,
        ..Default::default()
    };
    let Some(plan) = idx_str.and_then(|s| s.to_str().ok()) else {
        return f;
    };
    if plan.is_empty() {
        return f;
    }
    let intersect_lo = |cur: &mut Option<u64>, v: u64| {
        *cur = Some(cur.map_or(v, |prev| prev.max(v)));
    };
    let intersect_hi = |cur: &mut Option<u64>, v: u64| {
        *cur = Some(cur.map_or(v, |prev| prev.min(v)));
    };
    for (idx, tag) in plan.split(',').enumerate() {
        if idx >= args.len() {
            break;
        }
        match tag {
            "t=" => {
                if let Ok(v) = args.get::<i64>(idx) {
                    if v < 0 {
                        f.impossible = true;
                    } else {
                        let ms = v as u64;
                        intersect_lo(&mut f.from_ms, ms);
                        intersect_hi(&mut f.to_ms, ms);
                    }
                }
            }
            "t>=" => {
                if let Ok(v) = args.get::<i64>(idx)
                    && v > 0
                {
                    intersect_lo(&mut f.from_ms, v as u64);
                }
            }
            "t>" => {
                if let Ok(v) = args.get::<i64>(idx) {
                    let lo = if v < 0 {
                        0
                    } else {
                        (v as u64).saturating_add(1)
                    };
                    intersect_lo(&mut f.from_ms, lo);
                }
            }
            "t<=" => {
                if let Ok(v) = args.get::<i64>(idx) {
                    if v < 0 {
                        f.impossible = true;
                    } else {
                        intersect_hi(&mut f.to_ms, v as u64);
                    }
                }
            }
            "t<" => {
                if let Ok(v) = args.get::<i64>(idx) {
                    if v <= 0 {
                        f.impossible = true;
                    } else {
                        intersect_hi(&mut f.to_ms, (v as u64).saturating_sub(1));
                    }
                }
            }
            "s=" => {
                if let Ok(s) = args.get::<String>(idx)
                    && !s.is_empty()
                {
                    f.service = Some(s);
                }
            }
            "l=" => {
                if let Ok(s) = args.get::<String>(idx)
                    && let Some(sev) = Severity::parse(&s)
                {
                    f.min_level = Some(sev);
                }
            }
            "e=" => {
                if let Ok(s) = args.get::<String>(idx)
                    && !s.is_empty()
                {
                    f.event_name = Some(s);
                }
            }
            "r=" => {
                if let Ok(s) = args.get::<String>(idx)
                    && !s.is_empty()
                {
                    f.trace_id = Some(s);
                }
            }
            _ => {}
        }
    }
    if let (Some(lo), Some(hi)) = (f.from_ms, f.to_ms)
        && lo > hi
    {
        f.impossible = true;
    }
    f
}

fn build_scan_spec(f: &PushedStreamFilter) -> QuerySpec {
    let mut filter_exprs: Vec<String> = Vec::new();
    if let Some(tid) = &f.trace_id
        && !tid.contains('\'')
        && !tid.contains('\\')
    {
        filter_exprs.push(format!("trace_id == '{tid}'"));
    }
    if let Some(ev) = &f.event_name
        && !ev.contains('\'')
        && !ev.contains('\\')
    {
        filter_exprs.push(format!("event_name == '{ev}'"));
    }
    let filter = if filter_exprs.is_empty() {
        None
    } else {
        Filter::parse(&filter_exprs.join(" and ")).ok()
    };
    QuerySpec {
        from_ms: f.from_ms,
        to_ms: f.to_ms,
        min_level: f.min_level,
        service: f.service.clone(),
        filter,
        ..QuerySpec::default()
    }
}

fn select_stream_dirs(all_dirs: &[PathBuf], service: Option<&str>) -> Vec<PathBuf> {
    let Some(svc) = service else {
        return all_dirs.to_vec();
    };
    let want_slug = vela_core::sanitize_service_slug(svc);
    let mut out = Vec::new();
    for d in all_dirs {
        let dir_name = d.file_name().and_then(|n| n.to_str());
        // Always include `_other` so overflow services routed there are never missed,
        // and include any direct standalone stream dir that isn't inside `logs/`/`traces/`.
        let parent_is_signal = d
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .is_some_and(|p| p == "logs" || p == "traces");
        if !parent_is_signal
            || matches!(dir_name, Some("_other"))
            || dir_name == Some(want_slug.as_str())
        {
            out.push(d.clone());
        }
    }
    out
}

/// Virtual table exposing Vela log streams (`logs`).
#[repr(C)]
pub(crate) struct LogsVTab {
    base: sqlite3_vtab,
    state: Arc<SqlState>,
}

// SAFETY: SQLite manages `base` on the connection's owning thread; `state` is `Arc<SqlState>` (`Send + Sync`).
unsafe impl Send for LogsVTab {}
// SAFETY: `LogsVTab` is never shared across threads mutably; required only for `static Module<LogsVTab>`.
unsafe impl Sync for LogsVTab {}

// SAFETY: `base` is the first field and struct is `#[repr(C)]`.
unsafe impl VTab for LogsVTab {
    type Aux = Arc<SqlState>;
    type Cursor<'a> = StreamCursor<'a, LogSqlRow>;

    fn connect(
        db: &mut VTabConnection,
        aux: Option<&Self::Aux>,
        _module_name: &str,
        _database_name: &str,
        _table_name: &str,
        _args: &[&str],
    ) -> Result<(Cow<'static, CStr>, Self)> {
        db.config(VTabConfig::Innocuous)?;
        let state = Arc::clone(aux.ok_or_else(|| Error::ModuleError("missing SqlState".into()))?);
        Ok((
            Cow::Borrowed(LOGS_SCHEMA),
            Self {
                base: sqlite3_vtab::default(),
                state,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        plan_stream_index(info, false)
    }

    fn open(&self) -> Result<Self::Cursor<'_>> {
        Ok(StreamCursor::new(Arc::clone(&self.state), false))
    }
}

/// Virtual table exposing Vela trace span streams (`spans`).
#[repr(C)]
pub(crate) struct SpansVTab {
    base: sqlite3_vtab,
    state: Arc<SqlState>,
}

// SAFETY: SQLite manages `base` on the connection's owning thread; `state` is `Arc<SqlState>` (`Send + Sync`).
unsafe impl Send for SpansVTab {}
// SAFETY: `SpansVTab` is never shared across threads mutably; required only for `static Module<SpansVTab>`.
unsafe impl Sync for SpansVTab {}

// SAFETY: `base` is the first field and struct is `#[repr(C)]`.
unsafe impl VTab for SpansVTab {
    type Aux = Arc<SqlState>;
    type Cursor<'a> = StreamCursor<'a, SpanSqlRow>;

    fn connect(
        db: &mut VTabConnection,
        aux: Option<&Self::Aux>,
        _module_name: &str,
        _database_name: &str,
        _table_name: &str,
        _args: &[&str],
    ) -> Result<(Cow<'static, CStr>, Self)> {
        db.config(VTabConfig::Innocuous)?;
        let state = Arc::clone(aux.ok_or_else(|| Error::ModuleError("missing SqlState".into()))?);
        Ok((
            Cow::Borrowed(SPANS_SCHEMA),
            Self {
                base: sqlite3_vtab::default(),
                state,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        plan_stream_index(info, true)
    }

    fn open(&self) -> Result<Self::Cursor<'_>> {
        Ok(StreamCursor::new(Arc::clone(&self.state), true))
    }
}

pub(crate) trait StreamRow: Send + 'static {
    fn from_record(rec: &LogRecord, def: Option<&Definition>, force_redact: bool) -> Self;
    fn set_column(&self, ctx: &mut Context, col: c_int) -> Result<()>;
}

impl StreamRow for LogSqlRow {
    fn from_record(rec: &LogRecord, def: Option<&Definition>, force_redact: bool) -> Self {
        to_log_sql_row(rec, def, force_redact)
    }

    fn set_column(&self, ctx: &mut Context, col: c_int) -> Result<()> {
        match col {
            0 => ctx.set_result(self.ts_ms),
            1 => ctx.set_result(self.received_ns),
            2 => ctx.set_result(&self.service),
            3 => ctx.set_result(&self.level),
            4 => ctx.set_result(&self.event_name),
            5 => ctx.set_result(&self.trace_id),
            6 => ctx.set_result(&self.span_id),
            7 => ctx.set_result(&self.body),
            8 => ctx.set_result(&self.attributes),
            9 => ctx.set_result(&self.resource),
            10 => ctx.set_result(&self.scope),
            11 => ctx.set_result(&self.vela_key),
            _ => ctx.set_result(rusqlite::types::Null),
        }
    }
}

impl StreamRow for SpanSqlRow {
    fn from_record(rec: &LogRecord, def: Option<&Definition>, force_redact: bool) -> Self {
        to_span_sql_row(rec, def, force_redact)
    }

    fn set_column(&self, ctx: &mut Context, col: c_int) -> Result<()> {
        match col {
            0 => ctx.set_result(self.ts_ms),
            1 => ctx.set_result(self.end_ms),
            2 => ctx.set_result(self.duration_ms),
            3 => ctx.set_result(self.received_ns),
            4 => ctx.set_result(&self.service),
            5 => ctx.set_result(&self.name),
            6 => ctx.set_result(&self.kind),
            7 => ctx.set_result(&self.status),
            8 => ctx.set_result(&self.trace_id),
            9 => ctx.set_result(&self.span_id),
            10 => ctx.set_result(&self.parent_span_id),
            11 => ctx.set_result(&self.attributes),
            12 => ctx.set_result(&self.resource),
            13 => ctx.set_result(&self.scope),
            14 => ctx.set_result(&self.vela_key),
            _ => ctx.set_result(rusqlite::types::Null),
        }
    }
}

#[repr(C)]
pub(crate) struct StreamCursor<'a, R: StreamRow> {
    base: sqlite3_vtab_cursor,
    state: Arc<SqlState>,
    is_spans: bool,
    rx: Option<mpsc::Receiver<Vec<R>>>,
    cancel: Option<Arc<AtomicBool>>,
    worker: Option<JoinHandle<()>>,
    chunk: Vec<R>,
    chunk_idx: usize,
    rowid: i64,
    _marker: PhantomData<&'a ()>,
}

impl<R: StreamRow> StreamCursor<'_, R> {
    fn new(state: Arc<SqlState>, is_spans: bool) -> Self {
        Self {
            base: sqlite3_vtab_cursor::default(),
            state,
            is_spans,
            rx: None,
            cancel: None,
            worker: None,
            chunk: Vec::new(),
            chunk_idx: 0,
            rowid: 0,
            _marker: PhantomData,
        }
    }

    fn stop_worker(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel.store(true, Ordering::Release);
        }
        drop(self.rx.take());
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
        self.chunk.clear();
        self.chunk_idx = 0;
    }

    fn advance_chunk(&mut self) {
        self.chunk.clear();
        self.chunk_idx = 0;
        if let Some(rx) = &self.rx {
            while let Ok(batch) = rx.recv() {
                if !batch.is_empty() {
                    self.chunk = batch;
                    return;
                }
            }
            self.stop_worker();
        }
    }
}

impl<R: StreamRow> Drop for StreamCursor<'_, R> {
    fn drop(&mut self) {
        self.stop_worker();
    }
}

// SAFETY: `base` is the first field and struct is `#[repr(C)]`.
unsafe impl<R: StreamRow> VTabCursor for StreamCursor<'_, R> {
    fn filter(
        &mut self,
        _idx_num: c_int,
        idx_str: Option<&CStr>,
        args: &Filters<'_>,
    ) -> Result<()> {
        self.stop_worker();
        self.rowid = 0;

        let pushed = parse_stream_filter(
            idx_str,
            args,
            self.state.default_from_ms,
            self.state.default_to_ms,
        );
        let source_name = if self.is_spans { "traces" } else { "logs" };
        self.state.note_source_tried(source_name);

        let all_dirs = if self.is_spans {
            &self.state.trace_dirs
        } else {
            &self.state.log_dirs
        };

        let discovery_error = if self.is_spans {
            &self.state.trace_discovery_error
        } else {
            &self.state.log_discovery_error
        };
        if let Some(err) = discovery_error {
            self.state.note_unavailable(err.clone());
            return Ok(());
        }

        if pushed.impossible {
            if self.state.store_exists || !all_dirs.is_empty() {
                self.state.note_answered();
            }
            return Ok(());
        }

        if all_dirs.is_empty() {
            if self.state.store_exists {
                self.state.note_answered();
            } else {
                self.state
                    .note_unavailable(format!("no local {source_name} store found"));
            }
            return Ok(());
        }

        let dirs = select_stream_dirs(all_dirs, pushed.service.as_deref());
        if dirs.is_empty() {
            self.state.note_answered();
            return Ok(());
        }

        let scan_spec = build_scan_spec(&pushed);
        let from_ms = pushed.from_ms.unwrap_or(0);
        let to_ms = pushed.to_ms.unwrap_or(u64::MAX);
        let force_redact = self.state.force_redact;
        let state = Arc::clone(&self.state);
        let is_spans = self.is_spans;

        let (tx, rx) = mpsc::sync_channel::<Vec<R>>(CHANNEL_CAPACITY);
        let cancel = Arc::new(AtomicBool::new(false));
        let worker_cancel = Arc::clone(&cancel);

        let handle = std::thread::spawn(move || {
            let mut batch: Vec<R> = Vec::with_capacity(CHANNEL_BATCH_ROWS);
            let mut answered = false;
            let mut all_issues: Vec<String> = Vec::new();
            let mut stopped = false;

            'dirs: for dir in &dirs {
                if worker_cancel.load(Ordering::Acquire) || state.pace.expired() {
                    break;
                }
                let res = vela_fs::compute::visit_committed_stream(
                    dir,
                    from_ms,
                    false,
                    Some(&scan_spec),
                    None,
                    true,
                    &state.pace,
                    |_, rec, def| {
                        if worker_cancel.load(Ordering::Acquire) || state.pace.expired() {
                            stopped = true;
                            return ControlFlow::Break(());
                        }
                        let rec_ts_ms = rec.effective_unix_nano() / 1_000_000;
                        if rec_ts_ms < from_ms || rec_ts_ms > to_ms {
                            return ControlFlow::Continue(());
                        }
                        if is_spans {
                            let is_span_rec = rec.attributes.contains_key("otel.span")
                                || rec.event_name.as_deref() == Some("otel.span");
                            if !is_span_rec {
                                return ControlFlow::Continue(());
                            }
                        }
                        batch.push(R::from_record(rec, def, force_redact));
                        if batch.len() >= CHANNEL_BATCH_ROWS {
                            let send = std::mem::replace(
                                &mut batch,
                                Vec::with_capacity(CHANNEL_BATCH_ROWS),
                            );
                            if tx.send(send).is_err() {
                                stopped = true;
                                return ControlFlow::Break(());
                            }
                        }
                        ControlFlow::Continue(())
                    },
                );
                match res {
                    Ok(issues) => {
                        answered = true;
                        for issue in issues {
                            if !all_issues.contains(&issue) {
                                all_issues.push(issue);
                            }
                        }
                    }
                    Err(vela_fs::FsError::UnsupportedFormat(p)) => {
                        all_issues.push(format!("{}:{}", vela_fs::UNSUPPORTED, p.display()));
                    }
                    Err(err) => {
                        all_issues.push(format!("scan_error:{err}"));
                    }
                }
                if stopped {
                    break 'dirs;
                }
            }
            if !batch.is_empty() && !worker_cancel.load(Ordering::Acquire) {
                let _ = tx.send(batch);
            }
            if answered {
                state.note_answered();
            } else if !all_issues.is_empty() {
                state.note_unavailable(all_issues.join("; "));
            }
            if !all_issues.is_empty() {
                state.note_partial(all_issues);
            }
        });

        self.rx = Some(rx);
        self.cancel = Some(cancel);
        self.worker = Some(handle);
        self.advance_chunk();
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.rowid += 1;
        self.chunk_idx += 1;
        if self.chunk_idx >= self.chunk.len() {
            self.advance_chunk();
        }
        Ok(())
    }

    fn eof(&self) -> bool {
        self.chunk_idx >= self.chunk.len()
    }

    fn column(&self, ctx: &mut Context, col: c_int) -> Result<()> {
        if let Some(row) = self.chunk.get(self.chunk_idx) {
            row.set_column(ctx, col)
        } else {
            ctx.set_result(rusqlite::types::Null)
        }
    }

    fn rowid(&self) -> Result<i64> {
        Ok(self.rowid)
    }
}
