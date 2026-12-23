//! The columns of a view, and the batches made of its tables.

use datafusion::arrow::array::{
    ArrayRef, Float64Builder, Int64Array, ListArray, NullBufferBuilder, RecordBatch,
    RecordBatchOptions, StringViewArray, StringViewBuilder, StructArray, UInt32Array,
};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::error::Result as DfResult;
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use vela_compute::Scalar;
use vela_core::diagnostics::{scrub_definition, scrub_record};
use vela_core::{Definition, LogRecord};
use vela_fs::compute::views::{Measure, Table, View, Wanted, plain};

/// Stands for a value that the view could not keep.
/// An object, a list, or a null.
const NOT_KEPT: &str = "(not kept)";

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Column {
    Time,
    Signal,
    Stream,
    /// By its place among the sorted fields.
    Field(usize),
    Records,
    /// These are of a measure, by its place.
    Count(usize),
    Sum(usize),
    Min(usize),
    Max(usize),
    Hist(usize),
}

pub(super) struct Columns {
    pub schema: SchemaRef,
    kinds: Vec<Column>,
    /// As the configuration names them.
    fields: Vec<String>,
    measures: Vec<(String, Vec<f64>)>,
}

/// The type of a distribution: all that `histogram_quantile` needs.
fn bucket_fields() -> Fields {
    Fields::from(vec![
        Field::new("above", DataType::Float64, true),
        Field::new("upto", DataType::Float64, true),
        Field::new("n", DataType::Int64, false),
    ])
}
pub(super) fn hist_fields() -> Fields {
    let bucket = Field::new_list_field(DataType::Struct(bucket_fields()), false);
    Fields::from(vec![
        Field::new("sum", DataType::Float64, false),
        Field::new("min", DataType::Float64, false),
        Field::new("max", DataType::Float64, false),
        Field::new("buckets", DataType::List(Arc::new(bucket)), false),
    ])
}

/// What to call a field: the last part that people know it by, or more of it if that
/// is taken.
fn name(attr: &str, ends: &[&str], taken: &mut BTreeSet<String>) -> String {
    let own = attr.strip_prefix("attributes.").unwrap_or(attr);
    let short = own.strip_prefix("otel.span.").unwrap_or(own);
    let numbered = (2..).map(|n| format!("{}_{n}", plain(attr)));
    let mut names = [short, own, attr].into_iter().map(plain).chain(numbered);
    let free = |name: &String| {
        let mut all = ends.iter().map(|end| format!("{name}{end}"));
        !all.any(|name| taken.contains(&name))
    };
    let name = names.find(free).unwrap_or_default();
    taken.extend(ends.iter().map(|end| format!("{name}{end}")));
    name
}

impl Columns {
    pub(super) fn of(view: &View) -> Self {
        const ENDS: [&str; 5] = ["_count", "_sum", "_min", "_max", "_hist"];
        let mut taken: BTreeSet<String> = ["ts_ms", "signal", "stream", "records"]
            .map(Into::into)
            .into();
        let (int, text, double) = (DataType::Int64, DataType::Utf8View, DataType::Float64);
        let mut columns = vec![Column::Time, Column::Signal, Column::Stream];
        let mut all = vec![
            Field::new("ts_ms", int.clone(), false),
            Field::new("signal", text.clone(), false),
            Field::new("stream", text.clone(), false),
        ];
        for (i, attr) in view.sorted().into_iter().enumerate() {
            columns.push(Column::Field(i));
            all.push(Field::new(
                name(attr, &[""], &mut taken),
                text.clone(),
                true,
            ));
        }
        columns.push(Column::Records);
        all.push(Field::new("records", int.clone(), false));
        for (i, attr) in view.measures.keys().enumerate() {
            let name = name(attr, &ENDS, &mut taken);
            let of = [
                Column::Count,
                Column::Sum,
                Column::Min,
                Column::Max,
                Column::Hist,
            ];
            let hist = DataType::Struct(hist_fields());
            let types = [&int, &double, &double, &double, &hist];
            for ((of, end), kind) in of.iter().zip(ENDS).zip(types) {
                columns.push(of(i));
                let nullable = end != "_count";
                all.push(Field::new(format!("{name}{end}"), kind.clone(), nullable));
            }
        }
        Self {
            schema: Arc::new(Schema::new(all)),
            kinds: columns,
            fields: view.sorted().into_iter().map(str::to_owned).collect(),
            measures: (view.measures.iter())
                .map(|(attr, bounds)| (attr.clone(), bounds.clone()))
                .collect(),
        }
    }

    /// The columns of the fields.
    pub(super) fn names(&self) -> Vec<&str> {
        let all = self.kinds.iter().zip(self.schema.fields());
        all.filter(|(kind, _)| matches!(kind, Column::Field(_)))
            .map(|(_, field)| field.name().as_str())
            .collect()
    }

    pub(super) fn sql_type(&self, column: usize) -> &'static str {
        match self.schema.field(column).data_type() {
            DataType::Int64 => "BIGINT",
            DataType::Float64 => "DOUBLE",
            DataType::Struct(_) => "STRUCT",
            _ => "TEXT",
        }
    }

    pub(super) fn about(&self, column: usize) -> String {
        match self.kinds[column] {
            Column::Time => "start of the step (epoch ms)".into(),
            Column::Signal => "logs | traces".into(),
            Column::Stream => "directory of the stream, mostly the service".into(),
            Column::Field(i) => self.fields[i].clone(),
            Column::Records => "how many records the row stands for".into(),
            Column::Count(i) => format!("how many of them have a number in {}", self.measures[i].0),
            Column::Sum(_) => "sum of these numbers".into(),
            Column::Min(_) | Column::Max(_) => "NULL without numbers".into(),
            Column::Hist(_) => "for histogram_quantile(q, hist)".into(),
        }
    }

    /// Which columns of the view these need.
    pub(super) fn wanted(&self, projection: &[usize]) -> Wanted {
        let mut wanted = Wanted {
            fields: vec![false; self.fields.len()],
            measures: vec![false; self.measures.len()],
            buckets: vec![false; self.measures.len()],
        };
        for &column in projection {
            match self.kinds[column] {
                Column::Time | Column::Signal | Column::Stream | Column::Records => {}
                Column::Field(i) => wanted.fields[i] = true,
                // Only the kind says how many there are, which comes with either.
                Column::Count(i) | Column::Sum(i) | Column::Min(i) | Column::Max(i) => {
                    wanted.measures[i] = true;
                }
                Column::Hist(i) => {
                    wanted.measures[i] = true;
                    wanted.buckets[i] = true;
                }
            }
        }
        wanted
    }

    /// These rows of a table.
    pub(super) fn batch(
        &self,
        schema: &SchemaRef,
        projection: &[usize],
        (signal, stream): (&str, &str),
        table: &Table,
        rows: Range<usize>,
        redact: bool,
    ) -> DfResult<RecordBatch> {
        let len = rows.len();
        let values = table.values();
        let int = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
        let same = |text: &str| -> ArrayRef {
            Arc::new(StringViewArray::from_iter_values(std::iter::repeat_n(
                text, len,
            )))
        };
        let measured = |i: usize| Measured::of(&table.measures[i], &values, rows.clone());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(projection.len());
        for &column in projection {
            arrays.push(match self.kinds[column] {
                Column::Time => {
                    let steps = table.steps[rows.clone()].iter();
                    Arc::new(steps.map(|&step| int(step)).collect::<Int64Array>())
                }
                Column::Signal => same(signal),
                Column::Stream => same(stream),
                Column::Field(i) => {
                    let cells = &table.cells[i][rows.clone()];
                    texts(&self.fields[i], cells, &values, redact)?
                }
                Column::Records => {
                    let counts = table.counts[rows.clone()].iter();
                    Arc::new(counts.map(|&n| int(n)).collect::<Int64Array>())
                }
                Column::Count(i) => {
                    let mut counts = vec![0; len];
                    let numbers = table.measures[i].rows.iter().map(|&row| row as usize);
                    for row in numbers.filter(|row| rows.contains(row)) {
                        counts[row - rows.start] = int(table.counts[row]);
                    }
                    Arc::new(Int64Array::from(counts))
                }
                Column::Sum(i) => measured(i).doubles(|m, at| m.sums[at].as_f64()),
                Column::Min(i) => measured(i).doubles(|m, at| number(&values, m.min[at])),
                Column::Max(i) => measured(i).doubles(|m, at| number(&values, m.max[at])),
                Column::Hist(i) => measured(i).histograms(&self.measures[i].1)?,
            });
        }
        let options = RecordBatchOptions::new().with_row_count(Some(len));
        let batch = RecordBatch::try_new_with_options(Arc::clone(schema), arrays, &options)?;
        Ok(batch)
    }
}

fn number(values: &[Scalar], at: u32) -> f64 {
    match values[at as usize] {
        Scalar::Int(n) => n as f64,
        Scalar::Double(x) => x,
        _ => f64::NAN,
    }
}

/// The numbers of a measure in some rows.
struct Measured<'a> {
    measure: &'a Measure,
    values: &'a [Scalar],
    rows: Range<usize>,
    /// Those of them that have numbers, by their place in the measure.
    numbers: Range<usize>,
}
impl<'a> Measured<'a> {
    fn of(measure: &'a Measure, values: &'a [Scalar], rows: Range<usize>) -> Self {
        let at = |end: usize| measure.rows.partition_point(|&row| (row as usize) < end);
        Self {
            numbers: at(rows.start)..at(rows.end),
            measure,
            values,
            rows,
        }
    }

    /// For each row, the place of its numbers.
    fn places(&self) -> impl Iterator<Item = Option<usize>> + '_ {
        let mut numbers = self.numbers.clone().peekable();
        self.rows
            .clone()
            .map(move |row| numbers.next_if(|&at| self.measure.rows[at] as usize == row))
    }

    fn doubles(&self, of: impl Fn(&Measure, usize) -> f64) -> ArrayRef {
        let mut out = Float64Builder::with_capacity(self.rows.len());
        for at in self.places() {
            out.append_option(at.map(|at| of(self.measure, at)));
        }
        Arc::new(out.finish())
    }

    fn histograms(&self, bounds: &[f64]) -> DfResult<ArrayRef> {
        let mut valid = NullBufferBuilder::new(self.rows.len());
        let (mut sums, mut mins, mut maxs) = (Vec::new(), Vec::new(), Vec::new());
        let mut ends = vec![0_i32];
        let (mut above, mut upto) = (Vec::new(), Vec::new());
        let mut counts = Vec::new();
        for at in self.places() {
            valid.append(at.is_some());
            let least = |all: &Vec<u32>| at.map_or(0.0, |at| number(self.values, all[at]));
            sums.push(at.map_or(0.0, |at| self.measure.sums[at].as_f64()));
            mins.push(least(&self.measure.min));
            maxs.push(least(&self.measure.max));
            for &(bucket, n) in at.map_or(&[][..], |at| self.measure.buckets(at)) {
                let bucket = usize::from(bucket);
                above.push(bucket.checked_sub(1).map(|below| bounds[below]));
                upto.push(bounds.get(bucket).copied());
                counts.push(i64::try_from(n).unwrap_or(i64::MAX));
            }
            ends.push(i32::try_from(counts.len()).expect("a batch has fewer than 2^31 buckets"));
        }
        let doubles = |all: Vec<f64>| -> ArrayRef {
            Arc::new(datafusion::arrow::array::Float64Array::from(all))
        };
        let bounds = |all: Vec<Option<f64>>| -> ArrayRef {
            Arc::new(datafusion::arrow::array::Float64Array::from(all))
        };
        let buckets = StructArray::try_new(
            bucket_fields(),
            vec![
                bounds(above),
                bounds(upto),
                Arc::new(Int64Array::from(counts)),
            ],
            None,
        )?;
        let item = Field::new_list_field(DataType::Struct(bucket_fields()), false);
        let ends = OffsetBuffer::new(ScalarBuffer::from(ends));
        let lists = ListArray::try_new(Arc::new(item), ends, Arc::new(buckets), None)?;
        let parts: Vec<ArrayRef> =
            vec![doubles(sums), doubles(mins), doubles(maxs), Arc::new(lists)];
        let all = StructArray::try_new(hist_fields(), parts, valid.finish())?;
        Ok(Arc::new(all))
    }
}

/// The values of a field as `->>` shows them, each made once.
fn texts(attr: &str, cells: &[u32], values: &[Scalar], redact: bool) -> DfResult<ArrayRef> {
    let mut places: Vec<Option<u32>> = vec![None; values.len()];
    let mut distinct = StringViewBuilder::new();
    let mut n = 0;
    let mut indexes = Vec::with_capacity(cells.len());
    for &cell in cells {
        let place = places[cell as usize].unwrap_or_else(|| {
            distinct.append_option(text(attr, &values[cell as usize], redact));
            n += 1;
            n - 1
        });
        places[cell as usize] = Some(place);
        indexes.push(place);
    }
    Ok(take(&distinct.finish(), &UInt32Array::from(indexes), None)?)
}

/// `None` if the records do not have the field.
fn text(attr: &str, value: &Scalar, redact: bool) -> Option<String> {
    use serde_json::Value;
    let value = match value {
        Scalar::Missing => return None,
        Scalar::Bool(b) => Value::from(*b),
        Scalar::Int(n) => Value::from(*n),
        Scalar::Double(x) => Value::from(*x),
        Scalar::String(text) => Value::from(&**text),
        _ => Value::from(NOT_KEPT),
    };
    let value = if redact {
        scrubbed(attr, value)?
    } else {
        value
    };
    Some(match value {
        Value::String(text) => text,
        other => other.to_string(),
    })
}

/// The value as a record with it would show it: `None` if its name alone is a reason
/// to leave it out.
fn scrubbed(attr: &str, value: serde_json::Value) -> Option<serde_json::Value> {
    let own = attr.strip_prefix("attributes.").unwrap_or(attr);
    if attr == "service" || own.starts_with("resource.") {
        let key = own.strip_prefix("resource.").unwrap_or("service.name");
        let mut definition = Definition::service("");
        let resource = serde_json::json!({"attributes": {key: value}});
        definition.resource = resource.as_object().cloned();
        scrub_definition(&mut definition);
        let mut attributes = definition.resource?.remove("attributes")?;
        return attributes.get_mut(key).map(serde_json::Value::take);
    }
    let mut record = LogRecord::default();
    if own == attr {
        // The level is one of six words, and an event name is scrubbed as a body.
        record.body = Some(value);
        scrub_record(&mut record);
        return record.body;
    }
    record.attributes.insert(own.to_owned(), value);
    scrub_record(&mut record);
    record.attributes.remove(own)
}
