//! The messages of agents are written again now and then. This lets one copy of
//! each pass, before its body is read. All copies are equal, so any will do, and
//! what a query asks of the columns is the same for each.

use super::columns::{Batch, Column, MESSAGE_KEY, Output, schema};
use super::rows::Sources;
use crate::state::SqlState;
use datafusion::arrow::array::{Array as _, ArrayRef, AsArray as _, RecordBatch, new_null_array};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::error::Result as DfResult;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::PhysicalExpr;
use std::collections::HashSet;
use std::hash::{BuildHasher as _, RandomState};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use vela_core::{Definition, LogRecord};
use vela_fs::compute::{Member, Rows};

/// 128 bits, so that two messages never share one by chance.
type Key = (u64, u64);

/// The messages that a scan has given, over all of its partitions.
pub(super) struct Seen {
    hashers: [RandomState; 2],
    keys: Mutex<(HashSet<Key>, MemoryReservation)>,
}

impl Seen {
    pub(super) fn new(state: &SqlState) -> Self {
        let memory = MemoryConsumer::new("messages").register(&state.memory);
        Self {
            hashers: [RandomState::new(), RandomState::new()],
            keys: Mutex::new((HashSet::new(), memory)),
        }
    }

    /// `None` if the scan has it already.
    fn add(&self, message: [Option<&str>; 3]) -> DfResult<Option<Key>> {
        let [a, b] = &self.hashers;
        let key = (a.hash_one(message), b.hash_one(message));
        let mut keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        let (keys, memory) = &mut *keys;
        if keys.len() == keys.capacity() {
            // It doubles, and has both tables while it does.
            memory.try_resize((keys.capacity().max(4) * 4) * size_of::<Key>())?;
        }
        Ok(keys.insert(key).then_some(key))
    }
}

pub(super) struct Copies {
    seen: Arc<Seen>,
    /// Filters of joins on the key, over the columns of the scan.
    joins: Vec<Arc<dyn PhysicalExpr>>,
    /// The columns of the scan, of which only the key is filled.
    schema: SchemaRef,
    places: Vec<Option<usize>>,
    key: [Output; 3],
    batch: Batch,
    /// What the last block added.
    added: Vec<Key>,
}

impl Copies {
    pub(super) fn new(
        seen: Arc<Seen>,
        outputs: &[Output],
        joins: Vec<Arc<dyn PhysicalExpr>>,
        force_redact: bool,
    ) -> Self {
        let columns: Vec<_> = outputs.iter().filter_map(Output::column).collect();
        let place = |column: &Column| MESSAGE_KEY.iter().position(|key| key == column);
        let fields = schema(&columns);
        let fields = fields.fields().iter();
        let fields = fields.map(|field| Field::clone(field).with_nullable(true));
        let key = MESSAGE_KEY.map(Output::Column);
        Self {
            seen,
            joins,
            schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
            places: columns.iter().map(place).collect(),
            batch: Batch::new(schema(&MESSAGE_KEY), &key, force_redact),
            key,
            added: Vec::new(),
        }
    }

    /// Whether to give this record.
    pub(super) fn takes(&mut self, rec: &LogRecord, def: Option<&Definition>) -> DfResult<bool> {
        self.batch.push(rec, def);
        Ok(!self.new_ones()?.is_empty())
    }

    /// Those of the rows to give. `None` if only the lines can tell.
    pub(super) fn first(&mut self, rows: &mut Rows<'_>) -> io::Result<DfResult<Option<Vec<u32>>>> {
        let members = [
            Member::Definition,
            Member::Attribute("vela.context.run"),
            Member::Attribute("vela.message.id"),
        ];
        if !rows.load(&members)? {
            return Ok(Ok(None));
        }
        let all = rows.all();
        let read =
            Sources::new(rows, &self.key, self.batch.scrub).append(&mut self.batch, 0..all.len());
        if let Err(damage) = read {
            self.batch.clear();
            return Err(damage);
        }
        let new = self.new_ones();
        Ok(new.map(|new| Some(new.into_iter().map(|at| all[at]).collect())))
    }

    /// Lets others give what the last block could not.
    pub(super) fn give_back(&mut self) {
        let mut keys = self
            .seen
            .keys
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for key in self.added.drain(..) {
            keys.0.remove(&key);
        }
    }

    /// The places in the batch of what a join can want and nobody has given.
    fn new_ones(&mut self) -> DfResult<Vec<usize>> {
        let batch = self.batch.finish()?;
        let mut wanted = vec![true; batch.num_rows()];
        if !self.joins.is_empty() {
            let row = self.schema.fields().iter().zip(&self.places);
            let columns = row.map(|(field, place)| match place {
                Some(place) => Arc::clone(batch.column(*place)),
                None => new_null_array(field.data_type(), batch.num_rows()),
            });
            let columns: Vec<ArrayRef> = columns.collect();
            let scanned = RecordBatch::try_new(Arc::clone(&self.schema), columns)?;
            for join in &self.joins {
                let holds = join.evaluate(&scanned)?.into_array(batch.num_rows())?;
                let holds = holds.as_boolean();
                for (at, wanted) in wanted.iter_mut().enumerate() {
                    *wanted &= holds.is_valid(at) && holds.value(at);
                }
            }
        }
        let texts = [0, 1, 2].map(|at| batch.column(at).as_string::<i32>());
        self.added.clear();
        let mut new = Vec::new();
        for (at, _) in wanted.iter().enumerate().filter(|(_, wanted)| **wanted) {
            let message = texts.map(|text| text.is_valid(at).then(|| text.value(at)));
            // Without an id, nothing says that it is a copy.
            if message[2].is_none() {
                new.push(at);
            } else if let Some(key) = self.seen.add(message)? {
                self.added.push(key);
                new.push(at);
            }
        }
        Ok(new)
    }
}
