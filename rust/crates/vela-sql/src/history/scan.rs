//! Reads the parts of a view and the records that have none, with several threads.

use super::Stream;
use super::columns::Columns;
use crate::state::SqlState;
use crate::streams::Gate;
use crate::streams::times::Range;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::exec_err;
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::streaming::PartitionStream;
use std::fmt;
use std::ops::ControlFlow;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use vela_fs::FsError;
use vela_fs::compute::views::{Kept, Table};

const BATCH_ROWS: usize = 8192;
/// Batches that wait for the reader of a partition.
const CHANNEL_CAPACITY: usize = 2;

/// One scan of a view.
pub(super) struct Scan {
    state: Arc<SqlState>,
    gate: Arc<Gate>,
    history: usize,
    columns: Arc<Columns>,
    projection: Vec<usize>,
    pub(super) schema: SchemaRef,
    streams: Vec<(Stream, Result<Option<Kept>, FsError>)>,
    /// The stream and the number of each piece.
    pieces: Vec<(usize, usize)>,
    range: Range,
}

impl Scan {
    pub(super) fn open(
        state: Arc<SqlState>,
        gate: Arc<Gate>,
        history: usize,
        streams: &[&Stream],
        range: Range,
        columns: Arc<Columns>,
        projection: Vec<usize>,
    ) -> DfResult<Arc<Self>> {
        let schema = Arc::new(columns.schema.project(&projection)?);
        let key = &state.histories[history].key;
        let mut all = Vec::new();
        let mut pieces = Vec::new();
        for &stream in streams.iter().filter(|_| !range.is_empty()) {
            let kept = Kept::open(&stream.dir, key, (range.from, range.to), &state.pace);
            if let Ok(Some(kept)) = &kept {
                pieces.extend((0..kept.pieces()).map(|piece| (all.len(), piece)));
            }
            all.push((stream.clone(), kept));
        }
        Ok(Arc::new(Self {
            state,
            gate,
            history,
            columns,
            projection,
            schema,
            streams: all,
            pieces,
            range,
        }))
    }

    pub(super) fn partitions(self: &Arc<Self>, most: usize) -> Vec<Arc<dyn PartitionStream>> {
        let of = most.min(self.pieces.len()).max(1);
        let partition = |number| -> Arc<dyn PartitionStream> {
            Arc::new(Partition {
                scan: Arc::clone(self),
                number,
                of,
            })
        };
        (0..of).map(partition).collect()
    }

    /// Notes what is known before anything is read.
    fn note(&self) {
        let state = &*self.state;
        let history = &state.histories[self.history];
        for (stream, kept) in &self.streams {
            state.note_source_tried(stream.signal);
            let reasons = match kept {
                Ok(Some(kept)) => kept.reasons(0),
                Ok(None) => vec!["the view is gone since the query began".into()],
                Err(FsError::UnsupportedFormat(path)) => {
                    vec![format!("{}:{}", vela_fs::UNSUPPORTED, path.display())]
                }
                Err(error) => vec![format!("scan_error:{error}")],
            };
            if reasons.iter().any(|reason| reason == vela_fs::PRUNED) {
                let range = (self.range.from, self.range.to);
                state.note_gone(&stream.dir, range, Some(&history.table));
            }
            if !reasons.is_empty() {
                state.note_partial(reasons);
            }
        }
        // Streams that only have another definition with this name.
        for other in state.histories.iter().filter(|h| h.name == history.name) {
            for stream in &other.streams {
                if !history.streams.iter().any(|own| own.dir == stream.dir) {
                    state.note_partial(vec![format!(
                        "{} of {} is another definition of this view: ask {}",
                        stream.signal, stream.name, other.table
                    )]);
                }
            }
        }
        state.note_answered();
    }

    fn read(&self, pieces: &[(usize, usize)], tx: &Sender<DfResult<RecordBatch>>) -> DfResult<()> {
        let pace = &self.state.pace;
        let wanted = self.columns.wanted(&self.projection);
        let is_over = || tx.is_closed() || pace.expired();
        let mut held = None;
        for &(number, piece) in pieces {
            let (stream, Ok(Some(kept))) = &self.streams[number] else {
                continue;
            };
            if held.is_none() {
                held = self.gate.enter(is_over);
            }
            if held.is_none() || is_over() {
                break;
            }
            let mut result = Ok(());
            let intact = kept.read(piece, &wanted, pace, &mut |table| {
                let sent = self.send(stream, table, tx, &mut held);
                sent.unwrap_or_else(|error| {
                    result = Err(error);
                    ControlFlow::Break(())
                })
            });
            result?;
            if !intact {
                self.state.note_partial(vec![format!(
                    "unreadable or damaged files in {} of {}",
                    stream.signal, stream.name
                )]);
            }
        }
        if pace.expired() {
            (self.state).note_partial(vec![vela_compute::EXHAUSTED.into()]);
        }
        Ok(())
    }

    /// Sends the rows of a table that are in the range. Breaks if nobody wants more.
    fn send(
        &self,
        stream: &Stream,
        table: &Table,
        tx: &Sender<DfResult<RecordBatch>>,
        place: &mut Option<crate::streams::Place>,
    ) -> DfResult<ControlFlow<()>> {
        let mut start = table.steps.partition_point(|&step| step < self.range.from);
        let end = table.steps.partition_point(|&step| step <= self.range.to);
        let redact = self.state.force_redact;
        while start < end {
            let next = end.min(start + BATCH_ROWS);
            let names = (stream.signal, stream.name.as_str());
            let rows = start..next;
            let columns = &self.columns;
            let batch =
                columns.batch(&self.schema, &self.projection, names, table, rows, redact)?;
            if let Err(error) = tx.try_send(Ok(batch)) {
                let tokio::sync::mpsc::error::TrySendError::Full(batch) = error else {
                    return Ok(ControlFlow::Break(()));
                };
                // Others may read while this one waits.
                *place = None;
                if tx.blocking_send(batch).is_err() {
                    return Ok(ControlFlow::Break(()));
                }
                *place = (self.gate).enter(|| tx.is_closed() || self.state.pace.expired());
                if place.is_none() {
                    return Ok(ControlFlow::Break(()));
                }
            }
            start = next;
        }
        Ok(ControlFlow::Continue(()))
    }
}

/// Every so many pieces of a scan.
struct Partition {
    scan: Arc<Scan>,
    number: usize,
    of: usize,
}

impl fmt::Debug for Partition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let table = &self.scan.state.histories[self.scan.history].table;
        write!(f, "{table} {}/{}", self.number, self.of)
    }
}

impl PartitionStream for Partition {
    fn schema(&self) -> &SchemaRef {
        &self.scan.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let scan = Arc::clone(&self.scan);
        if self.number == 0 {
            scan.note();
        }
        let schema = Arc::clone(&scan.schema);
        let mut stream = RecordBatchReceiverStream::builder(schema, CHANNEL_CAPACITY);
        let tx = stream.tx();
        let pieces = scan.pieces.iter().skip(self.number).step_by(self.of);
        let pieces: Vec<_> = pieces.copied().collect();
        stream.spawn_blocking(move || {
            catch_unwind(AssertUnwindSafe(|| scan.read(&pieces, &tx)))
                .unwrap_or_else(|_| exec_err!("reading a view failed unexpectedly"))
        });
        stream.build()
    }
}
