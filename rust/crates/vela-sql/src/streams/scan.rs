//! Reads the streams of one table for one scan of a query.

use super::Signal;
use super::columns::{Batch, Column, MESSAGE_KEY, Output, schema};
use super::copies::{Copies, Seen};
use super::json::absorb;
use super::pushdown::{Pushed, joined_trace_ids};
use super::rows::{Sources, members};
use super::times::Range;
use super::units::{Gate, Place, Unit, split};
use crate::late;
use crate::state::SqlState;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{config::ConfigOptions, exec_err, internal_err};
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, ReplaceChildrenOptions, apply_expression_roots,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, PlanProperties,
    SendableRecordBatchStream, Statistics, StatisticsArgs,
};
use futures::StreamExt as _;
use std::fmt;
use std::io;
use std::ops::ControlFlow;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::error::TrySendError;
use vela_core::compact::SPAN;
use vela_core::{Definition, LogRecord};
use vela_fs::compute::{Member, Position, Rows, Took, Visitor};

/// Batches that wait for the reader of a scan.
const CHANNEL_CAPACITY: usize = 2;
/// Rows of the first batch. Each next one has twice as many, so that a query
/// which needs only a few rows gets them soon.
const FIRST_ROWS: usize = 64;
const MAX_ROWS: usize = 2_048;
const MAX_BYTES: usize = 1 << 20;
/// Records between two looks at the filters that change while a query runs.
const LOOK_ROWS: usize = 256;
/// Rows that are added to a batch at once.
const CHUNK_ROWS: usize = 64;

#[derive(Clone)]
pub(super) struct StreamScan {
    state: Arc<SqlState>,
    signal: Signal,
    outputs: Vec<Output>,
    schema: SchemaRef,
    pushed: Pushed,
    limit: Option<usize>,
    /// Filters on the trace id that joins fill in once they have read their
    /// other side.
    joins: Vec<Arc<dyn PhysicalExpr>>,
    /// Filters on the time that are known once the query runs. That of an
    /// `ORDER BY` with a `LIMIT` narrows as it goes.
    times: Vec<Arc<dyn PhysicalExpr>>,
    units: Arc<Vec<Unit>>,
    gate: Arc<Gate>,
    /// The messages that some partition gives.
    seen: Arc<Seen>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl StreamScan {
    pub(super) fn new(
        state: Arc<SqlState>,
        signal: Signal,
        columns: Vec<Column>,
        pushed: Pushed,
        limit: Option<usize>,
        threads: usize,
        gate: Arc<Gate>,
    ) -> Self {
        let schema = schema(&columns);
        let dirs = streams(&state, signal, &pushed);
        // Few records are found faster than a split is.
        let threads = if limit.is_some() || pushed.is_narrow() {
            1
        } else {
            threads.max(1)
        };
        let units = split(&dirs, pushed.range(), threads, &state.pace);
        let partitions = threads.min(units.len()).max(1);
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            seen: Arc::new(Seen::new(&state)),
            state,
            signal,
            outputs: columns.into_iter().map(Output::Column).collect(),
            schema,
            pushed,
            limit,
            joins: Vec::new(),
            times: Vec::new(),
            units: Arc::new(units),
            gate,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(super) fn signal(&self) -> Signal {
        self.signal
    }

    /// Notes what the answer can say without reading, and whether that is all.
    fn note_source(&self) -> bool {
        let (state, source) = (&self.state, self.signal.source());
        let (dirs, error) = match self.signal {
            Signal::Logs => (&state.dirs.log_dirs, &state.dirs.log_error),
            Signal::Spans | Signal::Messages => (&state.dirs.trace_dirs, &state.dirs.trace_error),
        };
        state.note_source_tried(source);
        if let Some(error) = error {
            state.note_unavailable(error.clone());
            return true;
        }
        if dirs.is_empty() && !state.dirs.store_exists {
            state.note_unavailable(format!("no local {source} store found"));
            return true;
        }
        if dirs.is_empty()
            && let Some(reason) = state.not_given(source)
        {
            state.note_unavailable(reason);
            return true;
        }
        if self.units.is_empty() {
            state.note_answered();
        }
        self.units.is_empty()
    }

    fn place(&self, column: Column) -> Option<usize> {
        (self.outputs.iter()).position(|output| output.column() == Some(column))
    }

    /// Starts the reader, with what the joins know by now.
    fn read(&self, partition: usize) -> SendableRecordBatchStream {
        let mut pushed = self.pushed.clone();
        if let Some(at) = self.place(Column::TraceId) {
            for ids in (self.joins.iter()).filter_map(|e| joined_trace_ids(e, at)) {
                pushed.add_trace_ids(ids);
            }
        }
        pushed.narrow(Range::between(late::range(&self.times, &self.schema)));
        if pushed.impossible() {
            self.state.note_answered();
            return Box::pin(EmptyRecordBatchStream::new(Arc::clone(&self.schema)));
        }
        let force_redact = self.state.force_redact;
        let batch = Batch::new(Arc::clone(&self.schema), &self.outputs, force_redact);
        let mut stream =
            RecordBatchReceiverStream::builder(Arc::clone(&self.schema), CHANNEL_CAPACITY);
        let copies = (self.signal == Signal::Messages).then(|| {
            let seen = Arc::clone(&self.seen);
            Copies::new(seen, &self.outputs, self.joins.clone(), force_redact)
        });
        let mut reader = Reader {
            copies,
            state: Arc::clone(&self.state),
            signal: self.signal,
            pushed,
            batch,
            batch_rows: FIRST_ROWS,
            left: self.limit.unwrap_or(usize::MAX),
            tx: stream.tx(),
            times: self.times.clone(),
            schema: Arc::clone(&self.schema),
            range: Range::ALL,
            looked: 0,
            gate: Arc::clone(&self.gate),
            place: None,
        };
        let partitions = self.properties.partitioning.partition_count();
        let units = self.units.iter().skip(partition).step_by(partitions);
        let units: Vec<_> = units.cloned().collect();
        stream.spawn_blocking(move || guard(|| reader.run(&units)));
        stream.build()
    }
}

/// The streams to read.
fn streams(state: &SqlState, signal: Signal, pushed: &Pushed) -> Vec<PathBuf> {
    let dirs = match signal {
        Signal::Logs => &state.dirs.log_dirs,
        Signal::Spans => &state.dirs.trace_dirs,
        Signal::Messages => &state.dirs.message_dirs,
    };
    if pushed.impossible() {
        Vec::new()
    } else {
        pushed.select(dirs)
    }
}

/// A panic becomes an error of the query.
fn guard(read: impl FnOnce() -> DfResult<()>) -> DfResult<()> {
    catch_unwind(AssertUnwindSafe(read))
        .unwrap_or_else(|_| exec_err!("reading the store failed unexpectedly"))
}

impl fmt::Debug for StreamScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, f)
    }
}

impl DisplayAs for StreamScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let columns: Vec<_> = (self
            .schema
            .fields()
            .iter()
            .map(|field| field.name().as_str()))
        .collect();
        let table = self.signal.table();
        write!(f, "StreamScan: {table}, columns=[{}]", columns.join(", "))?;
        write!(f, ", {}", self.pushed)?;
        if let Some(limit) = self.limit {
            write!(f, ", limit={limit}")?;
        }
        write!(f, ", units={}", self.units.len())?;
        for filter in &self.joins {
            write!(f, ", join={filter}")?;
        }
        for filter in &self.times {
            write!(f, ", time={filter}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for StreamScan {
    fn name(&self) -> &'static str {
        "StreamScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        apply_expression_roots(self.joins.iter().chain(&self.times), f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!("a scan has no children")
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!("a scan has no children")
        }
    }

    /// A recursive query reads all messages each time.
    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let mut scan = Self::clone(&self);
        scan.seen = Arc::new(Seen::new(&self.state));
        Ok(Arc::new(scan))
    }

    /// Takes over what a projection only extracts from `attributes`, so that
    /// they need not become one JSON text first.
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
        // These filters name columns by their place.
        if !self.joins.is_empty() || !self.times.is_empty() || self.state.by_records() {
            return Ok(None);
        }
        let Some((outputs, schema, rest)) = absorb(projection, &self.outputs, &self.schema) else {
            return Ok(None);
        };
        let mut scan = self.clone();
        scan.outputs = outputs;
        scan.properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            self.properties.partitioning.clone(),
            self.properties.emission_type,
            self.properties.boundedness,
        ));
        scan.schema = schema;
        let projection = ProjectionExec::try_new(rest, Arc::new(scan))?;
        Ok(Some(Arc::new(projection)))
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DfResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut joins = Vec::new();
        if phase == FilterPushdownPhase::Post {
            let useful = |filter: &&Arc<dyn PhysicalExpr>| {
                let columns = collect_columns(filter);
                let mut columns = (columns.iter()).map(|c| self.outputs[c.index()].column());
                let of_key = |c: Option<Column>| c.is_some_and(|c| MESSAGE_KEY.contains(&c));
                filter.is::<DynamicFilterPhysicalExpr>()
                    && match self.signal {
                        Signal::Messages => columns.all(of_key),
                        _ => columns.any(|c| c == Some(Column::TraceId)),
                    }
            };
            let filters = result.parent_filters.iter().map(|parent| &parent.filter);
            joins.extend(filters.filter(useful).cloned());
        }
        let mut times = Vec::new();
        // With a limit, other rows would take the place of those left out.
        if self.limit.is_none() {
            let filters = result.parent_filters.iter().map(|parent| &parent.filter);
            times.extend(
                filters
                    .filter(|filter| late::is_late(filter, &self.schema))
                    .cloned(),
            );
        }
        // The join or the filter still checks every row.
        let answer = FilterPushdownPropagation::all_unsupported(result);
        if joins.is_empty() && times.is_empty() {
            return Ok(answer);
        }
        let mut scan = self.clone();
        scan.joins.extend(joins);
        scan.times.extend(times);
        Ok(answer.with_updated_node(Arc::new(scan)))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if self.note_source() {
            return Ok(Box::pin(EmptyRecordBatchStream::new(Arc::clone(
                &self.schema,
            ))));
        }
        let scan = self.clone();
        let rows = MetricBuilder::new(&self.metrics).output_rows(partition);
        // Nothing is read before the first batch is wanted. A join wants it
        // after its other side, and has set its filter by then.
        let stream = futures::stream::once(async move { scan.read(partition) })
            .flatten()
            .inspect(move |batch| {
                rows.add(batch.as_ref().map_or(0, RecordBatch::num_rows));
            });
        let schema = Arc::clone(&self.schema);
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    /// Tells a join which side to read first: the smaller one, whose trace ids
    /// then narrow the other scan.
    fn statistics_from_inputs(
        &self,
        _inputs: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DfResult<Arc<Statistics>> {
        let rows = self.pushed.estimated_rows();
        let rows = self.limit.map_or(rows, |limit| rows.min(limit));
        let mut statistics = Statistics::new_unknown(&self.schema);
        statistics.num_rows = Precision::Inexact(rows);
        Ok(Arc::new(statistics))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct Reader {
    /// Tells which messages to give.
    copies: Option<Copies>,
    state: Arc<SqlState>,
    signal: Signal,
    pushed: Pushed,
    batch: Batch,
    batch_rows: usize,
    /// Rows that the query still wants.
    left: usize,
    tx: Sender<DfResult<RecordBatch>>,
    times: Vec<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    /// The times that these filters allowed at the last look, and records since then.
    range: Range,
    looked: usize,
    gate: Arc<Gate>,
    place: Option<Place>,
}

impl Reader {
    fn run(&mut self, units: &[Unit]) -> DfResult<()> {
        let mut answered = units.is_empty();
        let mut failed = Vec::new();
        for unit in units {
            if self.left == 0 || !self.enter() {
                break;
            }
            self.look();
            if !unit.required && unit.range.and(self.range).is_empty() {
                continue;
            }
            let mut result = Ok(());
            match self.read(unit, &mut result) {
                Ok(issues) => {
                    answered = true;
                    if issues.iter().any(|issue| issue == vela_fs::PRUNED) {
                        let range = self.pushed.range();
                        (self.state).note_gone(&unit.dir, (range.from, range.to), None);
                    }
                    if !issues.is_empty() {
                        self.state.note_partial(issues);
                    }
                }
                Err(error) => {
                    failed.push(match error {
                        vela_fs::FsError::UnsupportedFormat(path) => {
                            format!("{}:{}", vela_fs::UNSUPPORTED, path.display())
                        }
                        error => format!("scan_error:{error}"),
                    });
                    self.state.note_partial(failed.clone());
                }
            }
            result?;
        }
        if self.state.pace.expired() {
            let reasons = vec![vela_compute::EXHAUSTED.into()];
            self.state.note_partial(reasons);
        }
        if answered {
            self.state.note_answered();
        } else if !failed.is_empty() {
            self.state.note_unavailable(failed.join("; "));
        }
        if self.batch.rows > 0 {
            let _: ControlFlow<()> = self.send()?;
        }
        Ok(())
    }

    fn read(
        &mut self,
        unit: &Unit,
        result: &mut DfResult<()>,
    ) -> Result<Vec<String>, vela_fs::FsError> {
        let state = Arc::clone(&self.state);
        // Messages from before the request are looked for, but not asked for.
        let from_ms = match self.signal {
            Signal::Messages => state.from_ms,
            _ => self.pushed.from_ms,
        };
        let from_ms = from_ms.unwrap_or(0);
        let query = self.pushed.clone();
        self.pushed.narrow(unit.range.and(self.range));
        let spec = self.pushed.spec();
        let mut visit = Visit {
            by_rows: !self.state.by_records(),
            unkeyed: unit.unkeyed,
            reader: self,
            result,
        };
        let read = match &unit.pinned {
            Some(pinned) => pinned.visit(from_ms, &spec, &state.pace, &mut visit),
            None => vela_fs::compute::visit_committed_rows(
                &unit.dir,
                from_ms,
                &spec,
                &state.pace,
                &mut visit,
            ),
        };
        self.pushed = query;
        read
    }

    fn look(&mut self) {
        self.range = Range::between(late::range(&self.times, &self.schema));
        self.looked = 0;
    }

    fn is_over(&self) -> bool {
        self.tx.is_closed() || self.state.pace.expired()
    }

    /// Takes a place among the readers. `false` if there is nothing to do.
    fn enter(&mut self) -> bool {
        if self.place.is_none() {
            self.place = self.gate.enter(|| self.is_over());
        }
        self.place.is_some() && !self.is_over()
    }

    fn visit(&mut self, rec: &LogRecord, def: Option<&Definition>) -> DfResult<ControlFlow<()>> {
        if self.is_over() {
            return Ok(ControlFlow::Break(()));
        }
        let is_span =
            || rec.attributes.contains_key(SPAN) || rec.event_name.as_deref() == Some(SPAN);
        if !self.pushed.admits(rec) || self.signal == Signal::Spans && !is_span() {
            return Ok(ControlFlow::Continue(()));
        }
        self.looked += 1;
        if self.looked >= LOOK_ROWS {
            self.look();
        }
        let ts_ms = rec.effective_unix_nano() / 1_000_000;
        if !(self.range.from..=self.range.to).contains(&ts_ms) {
            return Ok(ControlFlow::Continue(()));
        }
        if let Some(copies) = &mut self.copies
            && !copies.takes(rec, def)?
        {
            return Ok(ControlFlow::Continue(()));
        }
        self.batch.push(rec, def);
        self.added(1)
    }

    /// Sends the batch if it is full.
    fn added(&mut self, rows: usize) -> DfResult<ControlFlow<()>> {
        self.left -= rows;
        if self.left == 0 {
            return Ok(ControlFlow::Break(()));
        }
        if self.batch.rows >= self.batch_rows || self.batch.bytes >= MAX_BYTES {
            self.batch_rows = (self.batch_rows * 2).min(MAX_ROWS);
            return self.send();
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Takes what it wants of a block without its records.
    fn visit_rows(&mut self, rows: &mut Rows<'_>, result: &mut DfResult<()>) -> io::Result<Took> {
        if self.is_over() {
            return Ok(Took::Enough);
        }
        let late = !self.times.is_empty();
        if late {
            self.look();
            let (from, to) = rows.bounds();
            if self.range.and(Range { from, to }).is_empty() {
                return Ok(Took::All);
            }
            if !rows.load(&[Member::Time])? {
                return Ok(Took::Nothing);
            }
            let all = self.in_range(rows, rows.all());
            rows.keep(all);
        }
        if self.signal == Signal::Spans {
            let Some(spans) = spans(rows)? else {
                return Ok(Took::Nothing);
            };
            rows.keep(spans);
        }
        if !self.pushed.narrow_rows(rows)? {
            return Ok(Took::Nothing);
        }
        if rows.all().is_empty() {
            return Ok(Took::All);
        }
        let outputs = Arc::clone(&self.batch.outputs);
        let mut wanted = Vec::new();
        for output in &*outputs {
            let timed = [Column::DurationMs, Column::EndMs].map(Some);
            let Some(members) = members(output)
                .filter(|_| !timed.contains(&output.column()) || !rows.has_other_times())
            else {
                return Ok(Took::Nothing);
            };
            wanted.extend(members);
        }
        if let Some(copies) = &mut self.copies {
            match copies.first(rows)? {
                Ok(Some(first)) => rows.keep(first),
                Ok(None) => return Ok(Took::Nothing),
                Err(error) => {
                    *result = Err(error);
                    return Ok(Took::Enough);
                }
            }
            if rows.all().is_empty() {
                return Ok(Took::All);
            }
        }
        if rows.all().len() > self.left {
            rows.keep(rows.all()[..self.left].to_vec());
        }
        if !matches!(rows.load(&wanted), Ok(true)) {
            // Another copy may be readable.
            self.copies.iter_mut().for_each(Copies::give_back);
            return rows.load(&wanted).map(|_| Took::Nothing);
        }
        let rows = &*rows;
        let mut sources = Sources::new(rows, &outputs, self.batch.scrub);
        let all = rows.all();
        let chunk = if outputs.is_empty() {
            all.len()
        } else {
            CHUNK_ROWS
        };
        let mut start = 0;
        while start < all.len() {
            if self.is_over() {
                return Ok(Took::Enough);
            }
            let end = all.len().min(start + chunk);
            let mut parts: Vec<_> = std::iter::once(start..end).collect();
            if late {
                self.looked += end - start;
                if self.looked >= LOOK_ROWS {
                    self.look();
                }
                parts = self.runs(rows, start..end);
            }
            for part in parts {
                let added = part.len();
                if let Err(damage) = sources.append(&mut self.batch, part) {
                    self.batch.clear();
                    return Err(damage);
                }
                match self.added(added) {
                    Ok(ControlFlow::Continue(())) => {}
                    Ok(ControlFlow::Break(())) => return Ok(Took::Enough),
                    Err(error) => {
                        *result = Err(error);
                        return Ok(Took::Enough);
                    }
                }
            }
            start = end;
        }
        Ok(Took::All)
    }

    /// Those of the rows that the filters allow now.
    fn in_range(&self, rows: &Rows<'_>, some: &[u32]) -> Vec<u32> {
        let times = rows.numbers(Member::Time);
        let allowed = |row: &u32| {
            let ts_ms = times(*row).unwrap_or(0) / 1_000_000;
            (self.range.from..=self.range.to).contains(&ts_ms)
        };
        some.iter().copied().filter(allowed).collect()
    }

    /// The same for a part of all rows, by their places.
    fn runs(&self, rows: &Rows<'_>, part: std::ops::Range<usize>) -> Vec<std::ops::Range<usize>> {
        let some = &rows.all()[part.clone()];
        let allowed = self.in_range(rows, some);
        let mut runs: Vec<std::ops::Range<usize>> = Vec::new();
        for (at, row) in part.zip(some) {
            if allowed.binary_search(row).is_err() {
                continue;
            }
            match runs.last_mut() {
                Some(run) if run.end == at => run.end += 1,
                _ => runs.push(at..at + 1),
            }
        }
        runs
    }

    /// Stops the scan if nobody wants the rows any more. Others may read while
    /// this one waits, or they could wait for each other.
    fn send(&mut self) -> DfResult<ControlFlow<()>> {
        let batch = self.batch.finish()?;
        let open = match self.tx.try_send(Ok(batch)) {
            Ok(()) => true,
            Err(TrySendError::Closed(_)) => false,
            Err(TrySendError::Full(batch)) => {
                self.place = None;
                self.tx.blocking_send(batch).is_ok() && self.enter()
            }
        };
        Ok(if open {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        })
    }
}

/// The rows that are spans. `None` if only the lines can tell.
fn spans(rows: &mut Rows<'_>) -> io::Result<Option<Vec<u32>>> {
    if !rows.load(&[Member::IsSpan])? {
        return Ok(None);
    }
    let mut all = rows.all().to_vec();
    let is_span = rows.is_span();
    if all.iter().all(|&row| is_span(row)) {
        return Ok(Some(all));
    }
    drop(is_span);
    if !rows.load(&[Member::Event])? {
        return Ok(None);
    }
    let (is_span, implied) = (rows.is_span(), rows.implied_events());
    let mut others = all.clone();
    others.retain(|&row| !is_span(row) && !implied(row));
    if let Some(events) = rows.cells(Member::Event) {
        let mut found = others.clone();
        events.retain(&mut found, false, |name| name.json() == SPAN)?;
        others.retain(|row| found.binary_search(row).is_err());
    }
    all.retain(|row| others.binary_search(row).is_err());
    Ok(Some(all))
}

struct Visit<'a> {
    reader: &'a mut Reader,
    unkeyed: bool,
    by_rows: bool,
    result: &'a mut DfResult<()>,
}

impl Visitor for Visit<'_> {
    fn record(
        &mut self,
        _: &Position,
        rec: &LogRecord,
        def: Option<&Definition>,
    ) -> ControlFlow<()> {
        if self.unkeyed && vela_core::extract_vela_key_map(&rec.attributes).is_some() {
            // Written since then.
            return ControlFlow::Continue(());
        }
        self.reader.visit(rec, def).unwrap_or_else(|error| {
            *self.result = Err(error);
            ControlFlow::Break(())
        })
    }

    fn rows(&mut self, rows: &mut Rows<'_>) -> io::Result<Took> {
        self.reader.visit_rows(rows, self.result)
    }

    fn takes_rows(&self) -> bool {
        self.by_rows
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_panic_of_the_reader_is_an_error() {
        let error = super::guard(|| panic!("a test")).unwrap_err();
        assert!(error.to_string().contains("failed unexpectedly"));
    }
}
