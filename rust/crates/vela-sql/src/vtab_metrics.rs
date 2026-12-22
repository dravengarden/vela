//! Read-only `SQLite` virtual tables for Vela raw metrics (`metric_series` and
//! `metrics`), backed by ONE shared [`vela_fs::raw::PinnedSnapshot`] per query.

use crate::SqlState;
use rusqlite::vtab::{
    Context, Filters, IndexConstraintOp, IndexInfo, VTab, VTabConfig, VTabConnection, VTabCursor,
    sqlite3_vtab, sqlite3_vtab_cursor,
};
use rusqlite::{Error, Result};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::ffi::{CStr, c_int};
use std::marker::PhantomData;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use vela_core::Coverage;
use vela_core::raw::{Kind, Sample, SampleValue, Series, Temporality};
use vela_fs::raw::SqlMetricFilter;

const METRIC_CHANNEL_BATCH: usize = 256;
const METRIC_CHANNEL_CAPACITY: usize = 2;

const METRIC_SERIES_SCHEMA: &CStr = c"CREATE TABLE x(
    series_id INTEGER,
    service TEXT,
    name TEXT,
    kind TEXT,
    temporality TEXT,
    monotonic INTEGER,
    unit TEXT,
    labels TEXT,
    resource TEXT,
    scope TEXT
)";

const METRICS_SCHEMA: &CStr = c"CREATE TABLE x(
    ts_ms INTEGER,
    start_ms INTEGER,
    received_ns INTEGER,
    series_id INTEGER,
    service TEXT,
    name TEXT,
    kind TEXT,
    value REAL,
    value_int INTEGER,
    hist_count INTEGER,
    hist_sum REAL,
    hist_json TEXT,
    flags INTEGER
)";

// `metric_series` columns
const SERIES_COL_ID: c_int = 0;
const SERIES_COL_SERVICE: c_int = 1;
const SERIES_COL_NAME: c_int = 2;

// `metrics` columns
const METRIC_COL_TS_MS: c_int = 0;
const METRIC_COL_SERIES_ID: c_int = 3;
const METRIC_COL_SERVICE: c_int = 4;
const METRIC_COL_NAME: c_int = 5;

fn kind_parts(kind: Kind) -> (&'static str, Option<&'static str>, Option<i64>) {
    let temp = |t: Temporality| match t {
        Temporality::Delta => "delta",
        Temporality::Cumulative => "cumulative",
    };
    match kind {
        Kind::Gauge => ("gauge", None, None),
        Kind::Sum {
            temporality,
            monotonic,
        } => ("sum", Some(temp(temporality)), Some(i64::from(monotonic))),
        Kind::Explicit(t) => ("histogram", Some(temp(t)), None),
        Kind::Exponential(t) => ("exp_histogram", Some(temp(t)), None),
    }
}

fn scrub_str_if(s: &str, force_redact: bool) -> String {
    if !force_redact {
        return s.to_owned();
    }
    vela_core::diagnostics::scrub_text(&vela_core::redact_structured_str(s))
}

fn scrub_json_value(v: &Value, force_redact: bool) -> String {
    let raw = serde_json::to_string(v).unwrap_or_else(|_| "{}".into());
    scrub_str_if(&raw, force_redact)
}

struct MetricSeriesRow {
    series_id: i64,
    service: String,
    name: String,
    kind: &'static str,
    temporality: Option<&'static str>,
    monotonic: Option<i64>,
    unit: String,
    labels: String,
    resource: String,
    scope: String,
}

impl MetricSeriesRow {
    fn from_series(series_id: i64, s: &Series, force_redact: bool) -> Self {
        let (kind, temporality, monotonic) = kind_parts(s.kind);
        let labels = scrub_json_value(
            &Value::Object(
                s.labels
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            ),
            force_redact,
        );
        let resource = scrub_json_value(
            &Value::Object(
                s.resource
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            ),
            force_redact,
        );
        let mut scope_map = Map::new();
        if !s.scope.is_empty() {
            scope_map.insert("name".into(), Value::String(s.scope.clone()));
        }
        if !s.scope_version.is_empty() {
            scope_map.insert("version".into(), Value::String(s.scope_version.clone()));
        }
        if !s.scope_labels.is_empty() {
            scope_map.insert(
                "attributes".into(),
                Value::Object(
                    s.scope_labels
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                ),
            );
        }
        let scope = scrub_json_value(&Value::Object(scope_map), force_redact);
        Self {
            series_id,
            service: scrub_str_if(&s.service, force_redact),
            name: scrub_str_if(&s.name, force_redact),
            kind,
            temporality,
            monotonic,
            unit: scrub_str_if(&s.unit, force_redact),
            labels,
            resource,
            scope,
        }
    }
}

struct MetricSqlRow {
    ts_ms: i64,
    start_ms: i64,
    received_ns: i64,
    series_id: i64,
    service: String,
    name: String,
    kind: &'static str,
    value: Option<f64>,
    value_int: Option<i64>,
    hist_count: Option<i64>,
    hist_sum: Option<f64>,
    hist_json: Option<String>,
    flags: i64,
}

impl MetricSqlRow {
    fn from_sample(series_id: i64, sample: &Sample, force_redact: bool) -> Self {
        let (kind, _, _) = kind_parts(sample.series.kind);
        let (value, value_int, hist_count, hist_sum, hist_json) = match &sample.value {
            SampleValue::Stale => (None, None, None, None, None),
            SampleValue::Int(i) => (Some(*i as f64), Some(*i), None, None, None),
            SampleValue::Double(bits) => {
                let f = f64::from_bits(*bits);
                (f.is_finite().then_some(f), None, None, None, None)
            }
            SampleValue::Explicit(h) => {
                let json = serde_json::to_string(h).ok();
                (
                    None,
                    None,
                    Some(h.count.cast_signed()),
                    h.sum.filter(|v| v.is_finite()),
                    json,
                )
            }
            SampleValue::Exponential(h) => {
                let json = serde_json::to_string(h).ok();
                (
                    None,
                    None,
                    Some(h.count.cast_signed()),
                    h.sum.is_finite().then_some(h.sum),
                    json,
                )
            }
        };
        Self {
            ts_ms: (sample.event_ns / 1_000_000).cast_signed(),
            start_ms: (sample.start_ns / 1_000_000).cast_signed(),
            received_ns: sample.received_ns.cast_signed(),
            series_id,
            service: scrub_str_if(&sample.series.service, force_redact),
            name: scrub_str_if(&sample.series.name, force_redact),
            kind,
            value,
            value_int,
            hist_count,
            hist_sum,
            hist_json,
            flags: i64::from(sample.flags),
        }
    }
}

/// Virtual table exposing metric series metadata (`metric_series`).
#[repr(C)]
pub(crate) struct MetricSeriesVTab {
    base: sqlite3_vtab,
    state: Arc<SqlState>,
}

// SAFETY: SQLite manages `base` on the connection's owning thread; `state` is `Arc<SqlState>` (`Send + Sync`).
unsafe impl Send for MetricSeriesVTab {}
// SAFETY: `MetricSeriesVTab` is never shared across threads mutably; required only for `static Module<MetricSeriesVTab>`.
unsafe impl Sync for MetricSeriesVTab {}

// SAFETY: `base` is the first field and struct is `#[repr(C)]`.
unsafe impl VTab for MetricSeriesVTab {
    type Aux = Arc<SqlState>;
    type Cursor<'a> = MetricSeriesCursor<'a>;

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
            Cow::Borrowed(METRIC_SERIES_SCHEMA),
            Self {
                base: sqlite3_vtab::default(),
                state,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        let mut plan = String::new();
        let mut argv = 1_i32;
        let mut cost = 1_000.0_f64;
        for (constraint, mut usage) in info.constraints_and_usages() {
            if !constraint.is_usable()
                || constraint.operator() != IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ
            {
                continue;
            }
            let tag = match constraint.column() {
                SERIES_COL_ID => {
                    cost = 1.0;
                    Some("id=")
                }
                SERIES_COL_SERVICE => {
                    cost *= 0.2;
                    Some("s=")
                }
                SERIES_COL_NAME => {
                    cost *= 0.1;
                    Some("n=")
                }
                _ => None,
            };
            if let Some(tag) = tag {
                if !plan.is_empty() {
                    plan.push(',');
                }
                plan.push_str(tag);
                usage.set_argv_index(argv);
                usage.set_omit(false);
                argv += 1;
            }
        }
        info.set_idx_str(&plan)?;
        info.set_estimated_cost(cost);
        info.set_estimated_rows((cost as i64).max(1));
        Ok(true)
    }

    fn open(&self) -> Result<Self::Cursor<'_>> {
        Ok(MetricSeriesCursor {
            base: sqlite3_vtab_cursor::default(),
            state: Arc::clone(&self.state),
            rows: Vec::new(),
            pos: 0,
            _marker: PhantomData,
        })
    }
}

#[repr(C)]
pub(crate) struct MetricSeriesCursor<'a> {
    base: sqlite3_vtab_cursor,
    state: Arc<SqlState>,
    rows: Vec<MetricSeriesRow>,
    pos: usize,
    _marker: PhantomData<&'a ()>,
}

// SAFETY: `base` is the first field and struct is `#[repr(C)]`.
unsafe impl VTabCursor for MetricSeriesCursor<'_> {
    fn filter(
        &mut self,
        _idx_num: c_int,
        idx_str: Option<&CStr>,
        args: &Filters<'_>,
    ) -> Result<()> {
        self.rows.clear();
        self.pos = 0;

        let mut want_id: Option<i64> = None;
        let mut want_service: Option<String> = None;
        let mut want_name: Option<String> = None;
        if let Some(plan) = idx_str.and_then(|s| s.to_str().ok())
            && !plan.is_empty()
        {
            for (idx, tag) in plan.split(',').enumerate() {
                if idx >= args.len() {
                    break;
                }
                match tag {
                    "id=" => want_id = args.get::<i64>(idx).ok(),
                    "s=" => want_service = args.get::<String>(idx).ok(),
                    "n=" => want_name = args.get::<String>(idx).ok(),
                    _ => {}
                }
            }
        }

        let snap = self.state.metrics_snapshot();
        for src in snap.sources_tried() {
            self.state.note_source_tried(src);
        }
        match snap.base_coverage() {
            Coverage::Complete => self.state.note_answered(),
            Coverage::Partial | Coverage::Unverified => {
                self.state.note_answered();
                self.state.note_partial(snap.base_reasons().to_vec());
            }
            Coverage::Unavailable => {
                if !snap.exists() && self.state.store_exists {
                    self.state.note_answered();
                } else {
                    let msg = if snap.base_reasons().is_empty() {
                        "raw metrics unavailable".to_owned()
                    } else {
                        snap.base_reasons().join("; ")
                    };
                    self.state.note_unavailable(msg);
                }
                return Ok(());
            }
        }

        let force_redact = self.state.force_redact;
        if let Some(sid) = want_id {
            if let Some(s) = snap.series_by_id(sid)
                && want_service
                    .as_deref()
                    .is_none_or(|v| v == s.service.as_ref())
                && want_name.as_deref().is_none_or(|v| v == s.name.as_ref())
            {
                self.rows
                    .push(MetricSeriesRow::from_series(sid, s, force_redact));
            }
            return Ok(());
        }

        for (sid, s) in snap.series() {
            if want_service
                .as_deref()
                .is_some_and(|v| v != s.service.as_ref())
            {
                continue;
            }
            if want_name.as_deref().is_some_and(|v| v != s.name.as_ref()) {
                continue;
            }
            self.rows
                .push(MetricSeriesRow::from_series(*sid, s, force_redact));
        }
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.pos += 1;
        Ok(())
    }

    fn eof(&self) -> bool {
        self.pos >= self.rows.len()
    }

    fn column(&self, ctx: &mut Context, col: c_int) -> Result<()> {
        let Some(row) = self.rows.get(self.pos) else {
            return ctx.set_result(rusqlite::types::Null);
        };
        match col {
            0 => ctx.set_result(row.series_id),
            1 => ctx.set_result(&row.service),
            2 => ctx.set_result(&row.name),
            3 => ctx.set_result(row.kind),
            4 => ctx.set_result(row.temporality),
            5 => ctx.set_result(row.monotonic),
            6 => ctx.set_result(&row.unit),
            7 => ctx.set_result(&row.labels),
            8 => ctx.set_result(&row.resource),
            9 => ctx.set_result(&row.scope),
            _ => ctx.set_result(rusqlite::types::Null),
        }
    }

    fn rowid(&self) -> Result<i64> {
        Ok(self.rows.get(self.pos).map_or(0, |r| r.series_id))
    }
}

/// Virtual table streaming raw metric samples (`metrics`).
#[repr(C)]
pub(crate) struct MetricsVTab {
    base: sqlite3_vtab,
    state: Arc<SqlState>,
}

// SAFETY: SQLite manages `base` on the connection's owning thread; `state` is `Arc<SqlState>` (`Send + Sync`).
unsafe impl Send for MetricsVTab {}
// SAFETY: `MetricsVTab` is never shared across threads mutably; required only for `static Module<MetricsVTab>`.
unsafe impl Sync for MetricsVTab {}

// SAFETY: `base` is the first field and struct is `#[repr(C)]`.
unsafe impl VTab for MetricsVTab {
    type Aux = Arc<SqlState>;
    type Cursor<'a> = MetricsCursor<'a>;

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
            Cow::Borrowed(METRICS_SCHEMA),
            Self {
                base: sqlite3_vtab::default(),
                state,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        let mut plan = String::new();
        let mut argv = 1_i32;
        let mut cost = 500_000.0_f64;

        for (constraint, mut usage) in info.constraints_and_usages() {
            if !constraint.is_usable() {
                continue;
            }
            let tag = match (constraint.column(), constraint.operator()) {
                (METRIC_COL_TS_MS, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ) => {
                    cost *= 0.05;
                    Some("t=")
                }
                (METRIC_COL_TS_MS, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_GE) => {
                    cost *= 0.5;
                    Some("t>=")
                }
                (METRIC_COL_TS_MS, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_GT) => {
                    cost *= 0.5;
                    Some("t>")
                }
                (METRIC_COL_TS_MS, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_LE) => {
                    cost *= 0.5;
                    Some("t<=")
                }
                (METRIC_COL_TS_MS, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_LT) => {
                    cost *= 0.5;
                    Some("t<")
                }
                (METRIC_COL_SERIES_ID, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ) => {
                    cost *= 0.01;
                    Some("id=")
                }
                (METRIC_COL_SERVICE, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ) => {
                    cost *= 0.2;
                    Some("s=")
                }
                (METRIC_COL_NAME, IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ) => {
                    cost *= 0.05;
                    Some("n=")
                }
                _ => None,
            };
            if let Some(tag) = tag {
                if !plan.is_empty() {
                    plan.push(',');
                }
                plan.push_str(tag);
                usage.set_argv_index(argv);
                usage.set_omit(false);
                argv += 1;
            }
        }

        info.set_idx_str(&plan)?;
        info.set_estimated_cost(cost);
        info.set_estimated_rows((cost as i64).max(10));
        Ok(true)
    }

    fn open(&self) -> Result<Self::Cursor<'_>> {
        Ok(MetricsCursor {
            base: sqlite3_vtab_cursor::default(),
            state: Arc::clone(&self.state),
            rx: None,
            cancel: None,
            worker: None,
            chunk: Vec::new(),
            chunk_idx: 0,
            rowid: 0,
            _marker: PhantomData,
        })
    }
}

#[repr(C)]
pub(crate) struct MetricsCursor<'a> {
    base: sqlite3_vtab_cursor,
    state: Arc<SqlState>,
    rx: Option<mpsc::Receiver<Vec<MetricSqlRow>>>,
    cancel: Option<Arc<AtomicBool>>,
    worker: Option<JoinHandle<()>>,
    chunk: Vec<MetricSqlRow>,
    chunk_idx: usize,
    rowid: i64,
    _marker: PhantomData<&'a ()>,
}

impl MetricsCursor<'_> {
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

impl Drop for MetricsCursor<'_> {
    fn drop(&mut self) {
        self.stop_worker();
    }
}

// SAFETY: `base` is the first field and struct is `#[repr(C)]`.
unsafe impl VTabCursor for MetricsCursor<'_> {
    fn filter(
        &mut self,
        _idx_num: c_int,
        idx_str: Option<&CStr>,
        args: &Filters<'_>,
    ) -> Result<()> {
        self.stop_worker();
        self.rowid = 0;

        let mut from_ns: u64 = self
            .state
            .default_from_ms
            .map_or(0, |ms| ms.saturating_mul(1_000_000));
        let mut through_ns: u64 = self.state.default_to_ms.map_or(u64::MAX, |ms| {
            ms.saturating_mul(1_000_000).saturating_add(999_999)
        });
        let mut series_id: Option<i64> = None;
        let mut service: Option<String> = None;
        let mut name: Option<String> = None;
        let mut impossible = false;

        if let Some(plan) = idx_str.and_then(|s| s.to_str().ok())
            && !plan.is_empty()
        {
            for (idx, tag) in plan.split(',').enumerate() {
                if idx >= args.len() {
                    break;
                }
                match tag {
                    "t=" => {
                        if let Ok(v) = args.get::<i64>(idx) {
                            if v < 0 {
                                impossible = true;
                            } else {
                                let lo = (v as u64).saturating_mul(1_000_000);
                                let hi = lo.saturating_add(999_999);
                                from_ns = from_ns.max(lo);
                                through_ns = through_ns.min(hi);
                            }
                        }
                    }
                    "t>=" => {
                        if let Ok(v) = args.get::<i64>(idx)
                            && v > 0
                        {
                            from_ns = from_ns.max((v as u64).saturating_mul(1_000_000));
                        }
                    }
                    "t>" => {
                        if let Ok(v) = args.get::<i64>(idx)
                            && v >= 0
                        {
                            from_ns =
                                from_ns.max((v as u64).saturating_add(1).saturating_mul(1_000_000));
                        }
                    }
                    "t<=" => {
                        if let Ok(v) = args.get::<i64>(idx) {
                            if v < 0 {
                                impossible = true;
                            } else {
                                through_ns = through_ns.min(
                                    (v as u64).saturating_mul(1_000_000).saturating_add(999_999),
                                );
                            }
                        }
                    }
                    "t<" => {
                        if let Ok(v) = args.get::<i64>(idx) {
                            if v <= 0 {
                                impossible = true;
                            } else {
                                through_ns = through_ns.min(
                                    (v as u64)
                                        .saturating_sub(1)
                                        .saturating_mul(1_000_000)
                                        .saturating_add(999_999),
                                );
                            }
                        }
                    }
                    "id=" => series_id = args.get::<i64>(idx).ok(),
                    "s=" => service = args.get::<String>(idx).ok(),
                    "n=" => name = args.get::<String>(idx).ok(),
                    _ => {}
                }
            }
        }

        let snap = self.state.metrics_snapshot();
        for src in snap.sources_tried() {
            self.state.note_source_tried(src);
        }
        if snap.base_coverage() == Coverage::Unavailable {
            if !snap.exists() && self.state.store_exists {
                self.state.note_answered();
            } else {
                let msg = if snap.base_reasons().is_empty() {
                    "raw metrics unavailable".to_owned()
                } else {
                    snap.base_reasons().join("; ")
                };
                self.state.note_unavailable(msg);
            }
            return Ok(());
        }
        if impossible || from_ns > through_ns {
            self.state.note_answered();
            return Ok(());
        }

        let state = Arc::clone(&self.state);
        let force_redact = state.force_redact;
        let (tx, rx) = mpsc::sync_channel::<Vec<MetricSqlRow>>(METRIC_CHANNEL_CAPACITY);
        let cancel = Arc::new(AtomicBool::new(false));
        let worker_cancel = Arc::clone(&cancel);

        let handle = std::thread::spawn(move || {
            let snap = state.metrics_snapshot();
            let filter = SqlMetricFilter {
                from_ns,
                through_ns,
                name: name.as_deref(),
                service: service.as_deref(),
                series_id,
            };
            let mut batch: Vec<MetricSqlRow> = Vec::with_capacity(METRIC_CHANNEL_BATCH);
            let report = snap.scan_samples(&filter, &state.pace, |sid, sample| {
                if worker_cancel.load(Ordering::Acquire) || state.pace.expired() {
                    return ControlFlow::Break(());
                }
                batch.push(MetricSqlRow::from_sample(sid, sample, force_redact));
                if batch.len() >= METRIC_CHANNEL_BATCH {
                    let send =
                        std::mem::replace(&mut batch, Vec::with_capacity(METRIC_CHANNEL_BATCH));
                    if tx.send(send).is_err() {
                        return ControlFlow::Break(());
                    }
                }
                ControlFlow::Continue(())
            });
            if !batch.is_empty() && !worker_cancel.load(Ordering::Acquire) {
                let _ = tx.send(batch);
            }
            match report.coverage {
                Coverage::Complete => state.note_answered(),
                Coverage::Partial | Coverage::Unverified => {
                    state.note_answered();
                    state.note_partial(report.reasons);
                }
                Coverage::Unavailable => {
                    state.note_unavailable(report.reasons.join("; "));
                }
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
        let Some(row) = self.chunk.get(self.chunk_idx) else {
            return ctx.set_result(rusqlite::types::Null);
        };
        match col {
            0 => ctx.set_result(row.ts_ms),
            1 => ctx.set_result(row.start_ms),
            2 => ctx.set_result(row.received_ns),
            3 => ctx.set_result(row.series_id),
            4 => ctx.set_result(&row.service),
            5 => ctx.set_result(&row.name),
            6 => ctx.set_result(row.kind),
            7 => ctx.set_result(row.value),
            8 => ctx.set_result(row.value_int),
            9 => ctx.set_result(row.hist_count),
            10 => ctx.set_result(row.hist_sum),
            11 => ctx.set_result(&row.hist_json),
            12 => ctx.set_result(row.flags),
            _ => ctx.set_result(rusqlite::types::Null),
        }
    }

    fn rowid(&self) -> Result<i64> {
        Ok(self.rowid)
    }
}
