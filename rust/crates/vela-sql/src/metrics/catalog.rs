//! The series of one query: the pinned snapshot, and what the tables show of each series.

use super::rows::{kind_parts, scrub};
use crate::state::SqlState;
use datafusion::arrow::array::{
    Array as _, ArrayRef, AsArray as _, Int64Array, RecordBatch, StringArray, StringBuilder,
};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_plan::PhysicalExpr;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use vela_core::Coverage;
use vela_core::raw::Series;
use vela_fs::raw::{PinnedSnapshot, SqlMetricFilter};

/// The columns that both tables have and that are the same for all samples of a series.
pub(super) const IDENTITY: [&str; 4] = ["series_id", "service", "name", "kind"];

/// Metric names read one by one. With more, one pass over everything is cheaper.
const MAX_NAMES: usize = 8;

pub(super) struct Catalog {
    pub snapshot: PinnedSnapshot,
    /// The [`IDENTITY`] columns, redacted as shown. Row `i` is the series `i + 1`.
    pub identity: RecordBatch,
    /// By row, the first series of the same name and unit.
    metrics: Vec<i64>,
    _memory: MemoryReservation,
}

impl Catalog {
    pub fn open(state: &SqlState) -> Result<Self> {
        let dir = state.data_dir.as_deref();
        let dir = dir.unwrap_or_else(|| Path::new("/nonexistent-vela-metrics"));
        let snapshot = PinnedSnapshot::open(dir, &state.pace);
        let memory = MemoryConsumer::new("metric series").register(&state.memory);
        memory.try_grow(snapshot.memory_bytes())?;
        let series = snapshot.series();
        let kinds = series.iter().map(|(_, s)| kind_parts(s.kind).0);
        let columns: [ArrayRef; 4] = [
            Arc::new(Int64Array::from_iter_values(series.iter().map(|s| s.0))),
            Arc::new(shown(series, |s| &s.service, state.force_redact)),
            Arc::new(shown(series, |s| &s.name, state.force_redact)),
            Arc::new(StringArray::from_iter_values(kinds)),
        ];
        let identity = RecordBatch::try_from_iter_with_nullable(
            IDENTITY.into_iter().zip(columns).map(|(n, c)| (n, c, true)),
        )?;
        memory.try_grow(identity.get_array_memory_size() + size_of_val(series))?;
        let mut first = HashMap::new();
        let metrics = series
            .iter()
            .map(|(id, s)| *first.entry((&s.name, &s.unit)).or_insert(*id))
            .collect();
        Ok(Self {
            snapshot,
            identity,
            metrics,
            _memory: memory,
        })
    }

    /// A number that all series of one name and unit share.
    pub fn metric(&self, series_id: i64) -> i64 {
        let row = usize::try_from(series_id - 1).unwrap_or(usize::MAX);
        self.metrics.get(row).copied().unwrap_or(series_id)
    }

    pub fn text(&self, column: usize, series_id: i64) -> &str {
        let row = usize::try_from(series_id - 1).unwrap_or(usize::MAX);
        self.identity.column(column).as_string::<i32>().value(row)
    }

    /// The series that the filters allow, or `None` for all. A filter that fails
    /// here is left out: the rows are checked again above the scan.
    pub fn choose<'a>(
        &self,
        filters: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>,
    ) -> Option<BooleanBuffer> {
        let rows = self.identity.num_rows();
        let mut chosen: Option<BooleanBuffer> = None;
        for filter in filters {
            let Ok(result) = filter
                .evaluate(&self.identity)
                .and_then(|value| value.into_array(rows))
            else {
                continue;
            };
            let Some(result) = result.as_boolean_opt() else {
                continue;
            };
            let mut allowed = result.values().clone();
            if let Some(known) = result.nulls() {
                allowed = &allowed & known.inner();
            }
            chosen = Some(match chosen {
                Some(before) => &before & &allowed,
                None => allowed,
            });
        }
        chosen.filter(|chosen| chosen.count_set_bits() < rows)
    }

    /// The reads of the store that find all samples of the chosen series, once each.
    pub fn reads(&self, chosen: Option<&BooleanBuffer>) -> Vec<SqlMetricFilter<'_>> {
        let everything = SqlMetricFilter {
            through_ns: u64::MAX,
            ..SqlMetricFilter::default()
        };
        let Some(chosen) = chosen else {
            return vec![everything];
        };
        let series = self.snapshot.series();
        // The service too, if a name has only one.
        let mut names: BTreeMap<&str, Option<&str>> = BTreeMap::new();
        for row in chosen.set_indices() {
            let series = &series[row].1;
            let service = Some(series.service.as_ref());
            names
                .entry(series.name.as_ref())
                .and_modify(|s| *s = s.filter(|_| *s == service))
                .or_insert(service);
        }
        match names.len() {
            // No series has the number 0. The store still says what it has lost.
            0 => vec![SqlMetricFilter {
                series_id: Some(0),
                ..everything
            }],
            1..=MAX_NAMES => names
                .into_iter()
                .map(|(name, service)| SqlMetricFilter {
                    name: Some(name),
                    service,
                    ..everything
                })
                .collect(),
            _ => vec![everything],
        }
    }

    /// Reports the state of the store, and whether there is something to read. What it has
    /// lost does not matter to a query that asks for `nothing`.
    pub fn note(&self, state: &SqlState, nothing: bool) -> bool {
        state.note_source_tried("metrics");
        if let Some(reason) = state.not_given("metrics") {
            state.note_unavailable(reason);
            return false;
        }
        let reasons = self.snapshot.base_reasons();
        match self.snapshot.base_coverage() {
            Coverage::Complete => state.note_answered(),
            Coverage::Partial | Coverage::Unverified => {
                state.note_answered();
                if !nothing {
                    state.note_partial(reasons.to_vec());
                }
            }
            // A store without metrics.
            Coverage::Unavailable if !self.snapshot.exists() && state.dirs.store_exists => {
                state.note_answered();
                return false;
            }
            Coverage::Unavailable => {
                state.note_unavailable(if reasons.is_empty() {
                    "raw metrics unavailable".into()
                } else {
                    reasons.join("; ")
                });
                return false;
            }
        }
        !nothing
    }
}

/// One text of each series, redacted. Neighbours often share it.
fn shown(
    series: &[(i64, Arc<Series>)],
    text: impl Fn(&Series) -> &Arc<str>,
    redact: bool,
) -> StringArray {
    let mut out = StringBuilder::new();
    let mut last: Option<(&str, String)> = None;
    for (_, series) in series {
        let raw = text(series).as_ref();
        if last.as_ref().is_none_or(|(before, _)| *before != raw) {
            last = Some((raw, scrub(raw, redact)));
        }
        out.append_option(last.as_ref().map(|(_, shown)| shown));
    }
    out.finish()
}
