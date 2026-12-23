//! The scan of either table. One blocking thread reads, once the first row is asked.

use super::Table;
use super::catalog::{Catalog, IDENTITY};
use super::rows::{Batcher, Cell, sample_cell, series_cell};
use crate::late;
use crate::state::SqlState;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::{
    RecordBatchReceiverStreamBuilder, RecordBatchStreamAdapter,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties,
    Statistics,
};
use futures::StreamExt as _;
use std::fmt;
use std::ops::ControlFlow;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use vela_core::Coverage;
use vela_fs::raw::{SqlMetricFilter, SqlMetricScanReport};

/// Full batches that wait for the query.
const WAITING_BATCHES: usize = 2;

type Filters = Vec<Arc<dyn PhysicalExpr>>;

#[derive(Clone)]
pub(super) struct MetricScan {
    table: Table,
    state: Arc<SqlState>,
    catalog: Arc<Catalog>,
    projection: Vec<usize>,
    /// The first and last millisecond.
    range: (i64, i64),
    /// Filters on the identity of the series, from the query.
    filters: Filters,
    /// The same from joins, over the output columns. They are known only when the scan starts.
    dynamic: Filters,
    /// Filters on the time, over the output columns, that are known once the query runs.
    times: Filters,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl MetricScan {
    #[expect(clippy::too_many_arguments, reason = "called once")]
    pub fn new(
        table: Table,
        state: Arc<SqlState>,
        catalog: Arc<Catalog>,
        schema: SchemaRef,
        projection: Vec<usize>,
        range: (i64, i64),
        filters: Filters,
        limit: Option<usize>,
    ) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            table,
            state,
            catalog,
            projection,
            range,
            filters,
            dynamic: Vec::new(),
            times: Vec::new(),
            limit,
            properties: Arc::new(properties),
        }
    }

    fn read(&self, tx: Sender<Result<RecordBatch>>, batch_rows: usize) -> Result<()> {
        let nothing = self.range.0 > self.range.1 || self.range.1 < 0;
        if !self.catalog.note(&self.state, nothing) {
            return Ok(());
        }
        let identity = self.catalog.identity.schema();
        let mut filters = self.filters.clone();
        for filter in &self.dynamic {
            filters.push(reassign_expr_columns(Arc::clone(filter), &identity)?);
        }
        let limit = self.limit.unwrap_or(usize::MAX);
        let mut out = Output {
            rows: Batcher::new(
                self.schema(),
                self.projection.clone(),
                batch_rows.min(limit),
            ),
            tx,
            left: limit,
            failed: None,
        };
        let chosen = self.catalog.choose(&filters);
        let is_chosen = |id: i64| {
            let row = usize::try_from(id - 1).unwrap_or(usize::MAX);
            chosen.as_ref().is_none_or(|chosen| chosen.value(row))
        };
        match self.table {
            Table::Series => {
                let redact = self.state.force_redact;
                for (id, series) in self.catalog.snapshot.series() {
                    if is_chosen(*id) {
                        if self.expired() {
                            break;
                        }
                        let cell = |column| series_cell(&self.catalog, *id, series, redact, column);
                        if out.push(cell).is_break() {
                            break;
                        }
                    }
                }
            }
            Table::Samples => {
                let (from_ns, through_ns) = self.range_ns();
                for read in self.catalog.reads(chosen.as_ref()) {
                    let read = SqlMetricFilter {
                        from_ns,
                        through_ns,
                        ..read
                    };
                    let mut seen = 0_u64;
                    let mut stopped = false;
                    let snapshot = &self.catalog.snapshot;
                    let report =
                        snapshot.scan_samples(&read, &self.state.pace, |id, sequence, sample| {
                            seen += 1;
                            let ended =
                                seen.is_multiple_of(256) && (self.expired() || out.tx.is_closed());
                            let flow = if ended {
                                ControlFlow::Break(())
                            } else if is_chosen(id) {
                                out.push(|column| {
                                    sample_cell(&self.catalog, id, sample, sequence, column)
                                })
                            } else {
                                ControlFlow::Continue(())
                            };
                            stopped = flow.is_break();
                            flow
                        });
                    let out_of_time = report.out_of_time;
                    self.note(report);
                    if stopped || out_of_time {
                        break;
                    }
                }
            }
        }
        out.finish()
    }

    /// From and through in nanoseconds: a sample belongs to a millisecond with all of its parts.
    fn range_ns(&self) -> (u64, u64) {
        let (from, to) = self.range;
        let ms = |ms: i64| u64::try_from(ms).unwrap_or(0);
        (
            ms(from).saturating_mul(1_000_000),
            ms(to).saturating_mul(1_000_000).saturating_add(999_999),
        )
    }

    fn expired(&self) -> bool {
        let expired = self.state.pace.expired();
        if expired {
            self.state
                .note_partial(vec![vela_compute::EXHAUSTED.into()]);
        }
        expired
    }

    fn note(&self, report: SqlMetricScanReport) {
        match report.coverage {
            Coverage::Complete => {}
            Coverage::Partial | Coverage::Unverified => self.state.note_partial(report.reasons),
            Coverage::Unavailable => self.state.note_unavailable(report.reasons.join("; ")),
        }
    }
}

/// Where the rows of a scan go.
struct Output {
    rows: Batcher,
    tx: Sender<Result<RecordBatch>>,
    /// Rows until the limit.
    left: usize,
    failed: Option<DataFusionError>,
}

impl Output {
    /// Breaks once nobody needs more rows.
    fn push<'a>(&mut self, cell: impl Fn(usize) -> Cell<'a>) -> ControlFlow<()> {
        if self.left == 0 {
            return ControlFlow::Break(());
        }
        self.left -= 1;
        match self.rows.push(cell) {
            Ok(None) => {}
            Ok(Some(batch)) => {
                if self.tx.blocking_send(Ok(batch)).is_err() {
                    return ControlFlow::Break(());
                }
            }
            Err(error) => {
                self.failed = Some(error);
                return ControlFlow::Break(());
            }
        }
        if self.left == 0 {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn finish(mut self) -> Result<()> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        if let Some(batch) = self.rows.finish()? {
            // Without a receiver the query has ended.
            let _ = self.tx.blocking_send(Ok(batch));
        }
        Ok(())
    }
}

impl fmt::Debug for MetricScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, f)
    }
}

impl DisplayAs for MetricScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetricScan: {}", self.table.name())?;
        if self.table == Table::Samples {
            write!(f, ", ts_ms={}..={}", self.range.0, self.range.1)?;
        }
        for filter in self.filters.iter().chain(&self.dynamic).chain(&self.times) {
            write!(f, ", {filter}")?;
        }
        if let Some(limit) = self.limit {
            write!(f, ", limit={limit}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for MetricScan {
    fn name(&self) -> &'static str {
        "MetricScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    /// A join fills its filter only if it finds it here.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for filter in self.dynamic.iter().chain(&self.times) {
            if f(filter)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    /// Takes the filters of joins. The query's own came with the scan.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        result: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut scan = self.clone();
        if phase == FilterPushdownPhase::Post {
            let filters = result.parent_filters.iter().map(|f| &f.filter);
            let usable = filters.filter(|filter| {
                let columns = collect_columns(filter);
                !columns.is_empty()
                    && columns.iter().all(|c| IDENTITY.contains(&c.name()))
                    && !is_volatile(filter)
            });
            scan.dynamic.extend(usable.cloned());
        }
        // With a limit, other rows would take the place of those left out.
        if self.table == Table::Samples && self.limit.is_none() {
            let filters = result.parent_filters.iter().map(|f| &f.filter);
            let late = filters.filter(|filter| late::is_late(filter, &self.schema()));
            scan.times.extend(late.cloned());
        }
        let answer = FilterPushdownPropagation::all_unsupported(result);
        let more = (scan.dynamic.len(), scan.times.len()) != (self.dynamic.len(), self.times.len());
        Ok(if more {
            answer.with_updated_node(Arc::new(scan))
        } else {
            answer
        })
    }

    fn execute(&self, _: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let mut scan = self.clone();
        let schema = self.schema();
        let batch_rows = context.session_config().batch_size();
        // A join has filled its filter by the time it asks for the first row.
        let started = futures::stream::once(async move {
            let (from, to) = late::range(&scan.times, &scan.schema());
            scan.range = (scan.range.0.max(from), scan.range.1.min(to));
            let mut stream = RecordBatchReceiverStreamBuilder::new(scan.schema(), WAITING_BATCHES);
            let tx = stream.tx();
            stream.spawn_blocking(move || scan.read(tx, batch_rows));
            stream.build()
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            started.flatten(),
        )))
    }

    /// The number of series is known, so that a join keeps them and streams the
    /// samples. It is inexact: a count must read the table to report coverage.
    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let mut statistics = Statistics::new_unknown(&self.schema());
        if self.table == Table::Series {
            let rows = match self.catalog.choose(&self.filters) {
                Some(chosen) => chosen.count_set_bits(),
                None => self.catalog.identity.num_rows(),
            };
            statistics.num_rows = Precision::Inexact(rows.min(self.limit.unwrap_or(rows)));
        }
        Ok(Arc::new(statistics))
    }
}
