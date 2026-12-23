//! The columns of both tables, and record batches of only those a query asks for.

use super::Table;
use super::catalog::Catalog;
use datafusion::arrow::array::{
    ArrayRef, Float64Builder, Int64Builder, RecordBatch, RecordBatchOptions, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::error::Result;
use serde::Serialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::sync::Arc;
use vela_core::raw::{Kind, Sample, SampleValue, Series, Temporality};

/// Text in one batch, after which it is sent. Histograms and labels can be long.
const MAX_TEXT_BYTES: usize = 1 << 20;

const INT: DataType = DataType::Int64;
const REAL: DataType = DataType::Float64;
const TEXT: DataType = DataType::Utf8;

pub(super) fn schema(table: Table) -> SchemaRef {
    let columns: &[(&str, DataType)] = match table {
        // The order of `series_cell`.
        Table::Series => &[
            ("series_id", INT),
            ("service", TEXT),
            ("name", TEXT),
            ("kind", TEXT),
            ("temporality", TEXT),
            ("monotonic", INT),
            ("unit", TEXT),
            ("labels", TEXT),
            ("resource", TEXT),
            ("scope", TEXT),
        ],
        // The order of `sample_cell`.
        Table::Samples => &[
            ("ts_ms", INT),
            ("start_ms", INT),
            ("received_ns", INT),
            ("series_id", INT),
            ("service", TEXT),
            ("name", TEXT),
            ("kind", TEXT),
            ("value", REAL),
            ("value_int", INT),
            ("hist_count", INT),
            ("hist_sum", REAL),
            ("hist_json", TEXT),
            ("flags", INT),
            ("sample", TEXT),
        ],
    };
    let field = |(name, kind): &(&str, DataType)| Field::new(*name, kind.clone(), true);
    Arc::new(Schema::new(columns.iter().map(field).collect::<Vec<_>>()))
}

pub(super) enum Cell<'a> {
    Int(Option<i64>),
    Real(Option<f64>),
    Text(Option<Cow<'a, str>>),
}

fn text<'a>(text: impl Into<Cow<'a, str>>) -> Cell<'a> {
    Cell::Text(Some(text.into()))
}

pub(super) fn series_cell<'a>(
    catalog: &'a Catalog,
    id: i64,
    series: &'a Series,
    redact: bool,
    column: usize,
) -> Cell<'a> {
    let (_, temporality, monotonic) = kind_parts(series.kind);
    match column {
        0 => Cell::Int(Some(id)),
        1..=3 => text(catalog.text(column, id)),
        4 => Cell::Text(temporality.map(Cow::Borrowed)),
        5 => Cell::Int(monotonic),
        6 => text(scrub(&series.unit, redact)),
        7 => text(json(&series.labels, redact)),
        8 => text(json(&*series.resource, redact)),
        _ => text(json(&scope(series), redact)),
    }
}

/// `sequence` is the order in which samples were committed.
pub(super) fn sample_cell<'a>(
    catalog: &'a Catalog,
    series_id: i64,
    sample: &Sample,
    sequence: u64,
    column: usize,
) -> Cell<'a> {
    let value = &sample.value;
    match column {
        0 => Cell::Int(Some((sample.event_ns / 1_000_000).cast_signed())),
        1 => Cell::Int(Some((sample.start_ns / 1_000_000).cast_signed())),
        2 => Cell::Int(Some(sample.received_ns.cast_signed())),
        3 => Cell::Int(Some(series_id)),
        4..=6 => text(catalog.text(column - 3, series_id)),
        7 => Cell::Real(match value {
            SampleValue::Int(i) => Some(*i as f64),
            SampleValue::Double(bits) => Some(f64::from_bits(*bits)).filter(|v| v.is_finite()),
            _ => None,
        }),
        8 => Cell::Int(match value {
            SampleValue::Int(i) => Some(*i),
            _ => None,
        }),
        9 => Cell::Int(match value {
            SampleValue::Explicit(h) => Some(h.count.cast_signed()),
            SampleValue::Exponential(h) => Some(h.count.cast_signed()),
            _ => None,
        }),
        10 => Cell::Real(match value {
            SampleValue::Explicit(h) => h.sum.filter(|v| v.is_finite()),
            SampleValue::Exponential(h) => Some(h.sum).filter(|v| v.is_finite()),
            _ => None,
        }),
        11 => Cell::Text(match value {
            SampleValue::Explicit(h) => serde_json::to_string(h).ok().map(Cow::Owned),
            SampleValue::Exponential(h) => serde_json::to_string(h).ok().map(Cow::Owned),
            _ => None,
        }),
        12 => Cell::Int(Some(i64::from(sample.flags))),
        _ => text(super::sample::encode(
            sample,
            sequence,
            series_id,
            catalog.metric(series_id),
        )),
    }
}

/// Kind, temporality and whether a sum is monotonic.
pub(super) fn kind_parts(kind: Kind) -> (&'static str, Option<&'static str>, Option<i64>) {
    let name = |t: Temporality| match t {
        Temporality::Delta => "delta",
        Temporality::Cumulative => "cumulative",
    };
    match kind {
        Kind::Gauge => ("gauge", None, None),
        Kind::Sum {
            temporality,
            monotonic,
        } => ("sum", Some(name(temporality)), Some(i64::from(monotonic))),
        Kind::Explicit(t) => ("histogram", Some(name(t)), None),
        Kind::Exponential(t) => ("exp_histogram", Some(name(t)), None),
    }
}

pub(super) fn scrub(text: &str, redact: bool) -> String {
    if !redact {
        return text.to_owned();
    }
    vela_core::diagnostics::scrub_text(&vela_core::redact_structured_str(text))
}

fn json(value: &impl Serialize, redact: bool) -> String {
    let raw = serde_json::to_string(value).unwrap_or_else(|_| "{}".into());
    scrub(&raw, redact)
}

fn scope(series: &Series) -> Map<String, Value> {
    let mut scope = Map::new();
    if !series.scope.is_empty() {
        scope.insert("name".into(), series.scope.clone().into());
    }
    if !series.scope_version.is_empty() {
        scope.insert("version".into(), series.scope_version.clone().into());
    }
    if !series.scope_labels.is_empty() {
        let labels = series.scope_labels.clone();
        scope.insert("attributes".into(), labels.into_iter().collect());
    }
    scope
}

enum Builder {
    Int(Int64Builder),
    Real(Float64Builder),
    Text(StringBuilder),
}

/// Rows on their way into a batch.
pub(super) struct Batcher {
    schema: SchemaRef,
    projection: Vec<usize>,
    builders: Vec<Builder>,
    max_rows: usize,
    rows: usize,
    text_bytes: usize,
}

impl Batcher {
    /// `schema` is that of the `projection`.
    pub fn new(schema: SchemaRef, projection: Vec<usize>, max_rows: usize) -> Self {
        let builder = |field: &Arc<Field>| match field.data_type() {
            DataType::Int64 => Builder::Int(Int64Builder::new()),
            DataType::Float64 => Builder::Real(Float64Builder::new()),
            _ => Builder::Text(StringBuilder::new()),
        };
        Self {
            builders: schema.fields().iter().map(builder).collect(),
            schema,
            projection,
            max_rows: max_rows.max(1),
            rows: 0,
            text_bytes: 0,
        }
    }

    /// Adds a row and returns the batch once it is full.
    pub fn push<'a>(&mut self, cell: impl Fn(usize) -> Cell<'a>) -> Result<Option<RecordBatch>> {
        for (builder, column) in self.builders.iter_mut().zip(&self.projection) {
            match (builder, cell(*column)) {
                (Builder::Int(b), Cell::Int(v)) => b.append_option(v),
                (Builder::Real(b), Cell::Real(v)) => b.append_option(v),
                (Builder::Text(b), Cell::Text(v)) => {
                    self.text_bytes += v.as_ref().map_or(0, |v| v.len());
                    b.append_option(v);
                }
                _ => unreachable!("the cell has the type of its column"),
            }
        }
        self.rows += 1;
        if self.rows >= self.max_rows || self.text_bytes >= MAX_TEXT_BYTES {
            return self.finish();
        }
        Ok(None)
    }

    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        if self.rows == 0 {
            return Ok(None);
        }
        let columns = self.builders.iter_mut().map(|b| -> ArrayRef {
            match b {
                Builder::Int(b) => Arc::new(b.finish()),
                Builder::Real(b) => Arc::new(b.finish()),
                Builder::Text(b) => Arc::new(b.finish()),
            }
        });
        // `count(*)` asks for no column at all.
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let schema = Arc::clone(&self.schema);
        let batch = RecordBatch::try_new_with_options(schema, columns.collect(), &options)?;
        self.rows = 0;
        self.text_bytes = 0;
        Ok(Some(batch))
    }
}
