//! The functions of `requests` and `context`: what is in the lists of message
//! ids of a request, and what changed since the request before it.

mod lists;
#[cfg(test)]
mod tests;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanBuilder, Int64Builder, ListArray,
    StringArray, StringBuilder, StructArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::error::Result;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    ColumnarValue, PartitionEvaluator, ScalarUDF, Signature, Volatility, WindowUDF, WindowUDFImpl,
    create_udf,
};
use datafusion::prelude::SessionContext;
use lists::{EMPTY, List, Lists};
use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

pub(super) fn register(ctx: &SessionContext, memory: &Arc<dyn MemoryPool>) {
    let lists = Shared(Arc::new(Mutex::new(Lists::new(memory))));
    ctx.register_udf(first_text());
    ctx.register_udf(context_items());
    ctx.register_udf(context_lists(lists.clone()));
    ctx.register_udwf(WindowUDF::from(PreviousRequest {
        lists,
        signature: Signature::exact(
            vec![
                DataType::Utf8,
                DataType::Utf8,
                DataType::Utf8,
                DataType::Utf8,
                DataType::Binary,
            ],
            Volatility::Immutable,
        ),
    }));
}

/// `first_text(a, b, c)`: `COALESCE`, but not as `CASE`. The optimizer finds that
/// a filter makes that one constant, takes it out of the sort of a window, and
/// can lose the proof later. Then the query fails.
fn first_text() -> ScalarUDF {
    create_udf(
        "first_text",
        vec![DataType::Utf8; 3],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
            let columns = ColumnarValue::values_to_arrays(args)?;
            let row = |row: usize| {
                let mut texts = columns.iter().map(AsArray::as_string::<i32>);
                let text = texts.find(|texts| texts.is_valid(row))?;
                Some(text.value(row).to_owned())
            };
            let all = (0..columns[0].len()).map(row);
            Ok(ColumnarValue::Array(Arc::new(all.collect::<StringArray>())))
        }),
    )
}

/// A list of ids as the store has it. Anything else has none.
fn ids(list: &str) -> Vec<&str> {
    serde_json::from_str(list).unwrap_or_default()
}

const PARTS: [&str; 4] = ["instructions", "tools", "input", "output"];

fn item_fields() -> Fields {
    Fields::from(vec![
        Field::new("part", DataType::Utf8, false),
        Field::new("position", DataType::Int64, false),
        Field::new("message_id", DataType::Utf8, false),
    ])
}

/// `context_items(instructions, tools, input, output)`: the entries of all
/// four lists, with their part and position.
fn context_items() -> ScalarUDF {
    let item = Arc::new(Field::new("item", DataType::Struct(item_fields()), false));
    let list = DataType::List(Arc::clone(&item));
    create_udf(
        "context_items",
        vec![DataType::Utf8; PARTS.len()],
        list,
        Volatility::Immutable,
        Arc::new(move |args: &[ColumnarValue]| {
            let lists = ColumnarValue::values_to_arrays(args)?;
            let (mut parts, mut messages) = (StringBuilder::new(), StringBuilder::new());
            let mut positions = Int64Builder::new();
            let mut lengths = Vec::with_capacity(lists[0].len());
            for row in 0..lists[0].len() {
                let mut length = 0;
                for (list, part) in lists.iter().zip(PARTS) {
                    let list = list.as_string::<i32>();
                    if list.is_null(row) {
                        continue;
                    }
                    for (at, id) in (0..).zip(ids(list.value(row))) {
                        parts.append_value(part);
                        positions.append_value(at);
                        messages.append_value(id);
                        length += 1;
                    }
                }
                lengths.push(length);
            }
            let items = StructArray::try_new(
                item_fields(),
                vec![
                    Arc::new(parts.finish()),
                    Arc::new(positions.finish()),
                    Arc::new(messages.finish()),
                ],
                None,
            )?;
            let ends = OffsetBuffer::from_lengths(lengths);
            let list = ListArray::try_new(Arc::clone(&item), ends, Arc::new(items), None)?;
            Ok(ColumnarValue::Array(Arc::new(list)))
        }),
    )
}

/// The lists of one query.
#[derive(Clone)]
struct Shared(Arc<Mutex<Lists>>);

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Lists> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Lists")
    }
}
impl PartialEq for Shared {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Shared {}
impl Hash for Shared {
    fn hash<H: Hasher>(&self, hasher: &mut H) {
        Arc::as_ptr(&self.0).hash(hasher);
    }
}

/// `context_lists(instructions, tools, input)`: what a request sent, as a small
/// value that only [`PreviousRequest`] can read. NULL without `input`: then
/// nobody knows what was sent.
fn context_lists(lists: Shared) -> ScalarUDF {
    create_udf(
        "context_lists",
        vec![DataType::Utf8; 3],
        DataType::Binary,
        Volatility::Immutable,
        Arc::new(move |args: &[ColumnarValue]| {
            let parts = ColumnarValue::values_to_arrays(args)?;
            let mut out = BinaryBuilder::new();
            for row in 0..parts[0].len() {
                if parts[2].is_null(row) {
                    out.append_null();
                    continue;
                }
                let mut ends = Vec::with_capacity(3 * size_of::<List>());
                for (at, part) in parts.iter().enumerate() {
                    let end = if part.is_valid(row) {
                        let ids = ids(part.as_string::<i32>().value(row));
                        lists.lock().add(at, &ids)?
                    } else {
                        EMPTY
                    };
                    ends.extend(end.to_ne_bytes());
                }
                out.append_value(&ends);
            }
            Ok(ColumnarValue::Array(Arc::new(out.finish())))
        }),
    )
}

fn ends(value: &[u8]) -> Vec<List> {
    let (ends, _) = value.as_chunks();
    ends.iter().map(|end| List::from_ne_bytes(*end)).collect()
}

/// `previous_request(span_id, response_id, previous_response_id, agent, lists)`
/// over the requests of a run by time.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PreviousRequest {
    lists: Shared,
    signature: Signature,
}

fn previous_fields() -> Fields {
    Fields::from(vec![
        Field::new("span_id", DataType::Utf8, true),
        Field::new("inferred", DataType::Boolean, true),
        Field::new("kept", DataType::Int64, true),
        Field::new("added", DataType::Int64, true),
        Field::new("removed", DataType::Int64, true),
    ])
}

impl WindowUDFImpl for PreviousRequest {
    fn name(&self) -> &'static str {
        "previous_request"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(Run(self.lists.clone())))
    }

    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let of = DataType::Struct(previous_fields());
        Ok(Arc::new(Field::new(args.name(), of, true)))
    }
}

/// Finds the previous request of each one of a run.
#[derive(Debug)]
struct Run(Shared);

impl PartitionEvaluator for Run {
    fn evaluate_all(&mut self, values: &[ArrayRef], rows: usize) -> Result<ArrayRef> {
        let text = |column: usize, row: usize| {
            let texts = values[column].as_string::<i32>();
            texts.is_valid(row).then(|| texts.value(row))
        };
        let sent: &BinaryArray = values[4].as_binary();
        let lists = self.0.lock();
        let mut responses = HashMap::<&str, Vec<usize>>::new();
        for row in 0..rows {
            if let Some(response) = text(1, row) {
                responses.entry(response).or_default().push(row);
            }
        }
        let mut last = HashMap::new();
        let mut spans = StringBuilder::new();
        let mut inferred = BooleanBuilder::new();
        let mut counts = [(); 3].map(|()| Int64Builder::new());
        let mut found = Vec::with_capacity(rows);
        for row in 0..rows {
            let named = text(2, row).and_then(|named| {
                let all = responses.get(named)?;
                // A response can have more than one span. Clocks can differ too.
                let mut before = all.iter().rev().filter(|&&other| other < row);
                let mut after = all.iter().filter(|&&other| other > row);
                before.next().or_else(|| after.next()).copied()
            });
            let latest = last.insert(text(3, row), row);
            let previous = named.or(latest);
            found.push(previous.is_some());
            spans.append_option(previous.and_then(|row| text(0, row)));
            inferred.append_option(previous.map(|_| named.is_none()));
            let both = previous.filter(|&other| sent.is_valid(other) && sent.is_valid(row));
            let changes =
                both.map(|other| lists.compare(&ends(sent.value(other)), &ends(sent.value(row))));
            for (at, count) in counts.iter_mut().enumerate() {
                count.append_option(changes.map(|changes| changes[at]));
            }
        }
        let mut columns: Vec<ArrayRef> =
            vec![Arc::new(spans.finish()), Arc::new(inferred.finish())];
        columns.extend(
            counts
                .iter_mut()
                .map(|count| Arc::new(count.finish()) as ArrayRef),
        );
        let nulls = NullBuffer::from(found);
        let previous = StructArray::try_new(previous_fields(), columns, Some(nulls))?;
        Ok(Arc::new(previous))
    }
}
