//! The columns of `logs`, `spans` and `messages`, and the batches made of them.

use super::json::Documents;
use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, RecordBatch, RecordBatchOptions,
    StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::error::Result as DfResult;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::sync::Arc;
use vela_core::compact::SPAN;
use vela_core::diagnostics::Redaction;
use vela_core::{Definition, LogRecord, Severity};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Column {
    TsMs,
    EndMs,
    DurationMs,
    ReceivedNs,
    Service,
    Level,
    EventName,
    Name,
    Kind,
    Status,
    TraceId,
    SpanId,
    ParentSpanId,
    Body,
    Attributes,
    Resource,
    Scope,
    VelaKey,
    TsNs,
    Run,
    MessageId,
    Role,
    Type,
    ToolCallIds,
    ToolName,
    Bytes,
    Cut,
}

pub(super) const LOGS: &[Column] = &[
    Column::TsMs,
    Column::ReceivedNs,
    Column::Service,
    Column::Level,
    Column::EventName,
    Column::TraceId,
    Column::SpanId,
    Column::Body,
    Column::Attributes,
    Column::Resource,
    Column::Scope,
    Column::VelaKey,
    Column::TsNs,
];

pub(super) const SPANS: &[Column] = &[
    Column::TsMs,
    Column::EndMs,
    Column::DurationMs,
    Column::ReceivedNs,
    Column::Service,
    Column::Name,
    Column::Kind,
    Column::Status,
    Column::TraceId,
    Column::SpanId,
    Column::ParentSpanId,
    Column::Attributes,
    Column::Resource,
    Column::Scope,
    Column::VelaKey,
    Column::TsNs,
];

pub(super) const MESSAGES: &[Column] = &[
    Column::Run,
    Column::MessageId,
    Column::Service,
    Column::Role,
    Column::Type,
    Column::ToolCallIds,
    Column::ToolName,
    Column::Bytes,
    Column::Cut,
    Column::Body,
];

/// What tells one message from another. Records that agree in it are copies.
pub(super) const MESSAGE_KEY: [Column; 3] = [Column::Service, Column::Run, Column::MessageId];

pub(super) enum Cell<'a> {
    Int(Option<i64>),
    Bool(bool),
    Float(f64),
    Text(Option<Cow<'a, str>>),
}

impl Column {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::TsMs => "ts_ms",
            Self::EndMs => "end_ms",
            Self::DurationMs => "duration_ms",
            Self::ReceivedNs => "received_ns",
            Self::Service => "service",
            Self::Level => "level",
            Self::EventName => "event_name",
            Self::Name | Self::ToolName => "name",
            Self::Kind => "kind",
            Self::Status => "status",
            Self::TraceId => "trace_id",
            Self::SpanId => "span_id",
            Self::ParentSpanId => "parent_span_id",
            Self::Body => "body",
            Self::Attributes => "attributes",
            Self::Resource => "resource",
            Self::Scope => "scope",
            Self::VelaKey => "vela_key",
            Self::TsNs => "ts_ns",
            Self::Run => "run",
            Self::MessageId => "message_id",
            Self::Role => "role",
            Self::Type => "type",
            Self::ToolCallIds => "tool_call_ids",
            Self::Bytes => "bytes",
            Self::Cut => "cut",
        }
    }

    /// The attribute that a column of `messages` shows.
    pub(super) fn attribute(self) -> Option<&'static str> {
        Some(match self {
            Self::Run => "vela.context.run",
            Self::MessageId => "vela.message.id",
            Self::Role => "vela.message.role",
            Self::Type => "vela.message.type",
            Self::ToolCallIds => "vela.message.tool_call_ids",
            Self::ToolName => "vela.message.name",
            Self::Bytes => "vela.message.bytes",
            Self::Cut => "vela.message.cut",
            _ => return None,
        })
    }

    /// A text that a record has without its definition.
    pub(super) fn is_plain_text(self) -> bool {
        self.data_type() == DataType::Utf8
            && !matches!(
                self,
                Self::Service | Self::Level | Self::Attributes | Self::Resource | Self::Scope
            )
    }

    /// A column that [`Self::is_plain_text`], as the store has it.
    pub(super) fn text(self, rec: &LogRecord) -> Option<Cow<'_, str>> {
        match self.cell(rec, None) {
            Cell::Text(text) => text,
            Cell::Int(_) | Cell::Bool(_) | Cell::Float(_) => None,
        }
    }

    fn data_type(self) -> DataType {
        match self {
            Self::TsMs | Self::EndMs | Self::ReceivedNs | Self::TsNs | Self::Bytes => {
                DataType::Int64
            }
            Self::Cut => DataType::Boolean,
            Self::DurationMs => DataType::Float64,
            _ => DataType::Utf8,
        }
    }

    fn nullable(self) -> bool {
        matches!(
            self,
            Self::EventName
                | Self::Kind
                | Self::TraceId
                | Self::SpanId
                | Self::ParentSpanId
                | Self::Body
                | Self::VelaKey
        ) || self.attribute().is_some_and(|_| self != Self::Cut)
    }

    /// Whether scrubbing a record can change this column.
    pub(super) fn scrubbed(self) -> bool {
        !matches!(
            self,
            Self::TsMs | Self::ReceivedNs | Self::TsNs | Self::TraceId | Self::SpanId
        )
    }

    pub(super) fn cell<'a>(self, rec: &'a LogRecord, def: Option<&'a Definition>) -> Cell<'a> {
        let text = |text: &'a Option<String>| Cell::Text(text.as_deref().map(Cow::Borrowed));
        let some = |text: Cow<'a, str>| Cell::Text(Some(text));
        let int = |number| Cell::Int(Some(number));
        match self {
            Self::TsMs => int(ts_ms(rec)),
            Self::EndMs => int(end_ms(rec)),
            Self::DurationMs => Cell::Float(duration_ms(rec)),
            Self::ReceivedNs => int(rec.received_unix_nano.cast_signed()),
            Self::Service => some(def.map_or("unknown", Definition::row_service).into()),
            Self::Level => some(level(rec.severity_number, rec.severity_text.as_deref()).into()),
            Self::EventName => text(&rec.event_name),
            Self::Name => some(name(rec)),
            Self::Kind => Cell::Text(kind(rec)),
            Self::Status => some(status(rec).into()),
            Self::TraceId => text(&rec.trace_id),
            Self::SpanId => text(&rec.span_id),
            Self::ParentSpanId => Cell::Text(parent_span_id(rec).map(Cow::Borrowed)),
            Self::Body => Cell::Text(body(rec)),
            Self::Attributes => some(json(&rec.attributes)),
            Self::Resource => some(resource(def)),
            Self::Scope => some(
                def.and_then(|def| def.scope.as_ref())
                    .map_or("{}".into(), json),
            ),
            Self::VelaKey => {
                let key = vela_core::extract_vela_key_map(&rec.attributes);
                Cell::Text(key.map(Cow::Borrowed))
            }
            Self::TsNs => int(rec.effective_unix_nano().cast_signed()),
            Self::Bytes => Cell::Int(self.stored(rec).and_then(Value::as_i64)),
            Self::Cut => Cell::Bool(self.stored(rec).is_some_and(|cut| cut == true)),
            Self::Run
            | Self::MessageId
            | Self::Role
            | Self::Type
            | Self::ToolCallIds
            | Self::ToolName => Cell::Text(self.stored(rec).map(value_text)),
        }
    }

    fn stored(self, rec: &LogRecord) -> Option<&Value> {
        let value = rec.attributes.get(self.attribute()?)?;
        (!value.is_null()).then_some(value)
    }
}

pub(super) fn schema(columns: &[Column]) -> SchemaRef {
    let field = |c: &Column| Field::new(c.name(), c.data_type(), c.nullable());
    Arc::new(Schema::new(columns.iter().map(field).collect::<Vec<_>>()))
}

fn json(value: &impl serde::Serialize) -> Cow<'static, str> {
    serde_json::to_string(value).map_or("{}".into(), Cow::Owned)
}

fn ts_ms(rec: &LogRecord) -> i64 {
    (rec.effective_unix_nano() / 1_000_000).cast_signed()
}

pub(super) fn level(number: Option<u8>, text: Option<&str>) -> &'static str {
    match number {
        Some(1..=4) => "trace",
        Some(5..=8) => "debug",
        Some(9..=12) => "info",
        Some(13..=16) => "warning",
        Some(17..=20) => "error",
        Some(21..) => "critical",
        _ => text
            .and_then(Severity::parse)
            .map_or("info", Severity::as_str),
    }
}

fn body(rec: &LogRecord) -> Option<Cow<'_, str>> {
    rec.body.as_ref().map(value_text)
}

fn value_text(value: &Value) -> Cow<'_, str> {
    match value {
        Value::String(text) => text.into(),
        other => other.to_string().into(),
    }
}

fn resource(def: Option<&Definition>) -> Cow<'static, str> {
    let Some(resource) = def.and_then(|def| def.resource.as_ref()) else {
        return "{}".into();
    };
    match resource.get("attributes").and_then(Value::as_object) {
        Some(attributes) => json(attributes),
        None => json(resource),
    }
}

/// A member of the span itself, which is stored as an attribute.
fn span<'a>(rec: &'a LogRecord, member: &str) -> Option<&'a Value> {
    rec.attributes.get("otel.span")?.get(member)
}

fn name(rec: &LogRecord) -> Cow<'_, str> {
    let stored = || span(rec, "name").and_then(Value::as_str);
    body(rec).unwrap_or_else(|| stored().unwrap_or_default().into())
}

fn duration_ms(rec: &LogRecord) -> f64 {
    span(rec, "duration_ms")
        .and_then(Value::as_f64)
        .unwrap_or(0.0)
}

fn end_ms(rec: &LogRecord) -> i64 {
    let nanos = |v: &Value| v.as_u64().or_else(|| v.as_str()?.parse().ok());
    span(rec, "end_ms")
        .and_then(Value::as_i64)
        .or_else(|| {
            let end = span(rec, "end_unix_nano").and_then(nanos)?;
            Some((end / 1_000_000).cast_signed())
        })
        .unwrap_or_else(|| ts_ms(rec).saturating_add(duration_ms(rec).round() as i64))
}

fn kind(rec: &LogRecord) -> Option<Cow<'_, str>> {
    let kind = span(rec, "kind")?;
    if let Some(text) = kind.as_str() {
        return Some(text.into());
    }
    let name = match kind.as_i64()? {
        1 => "internal",
        2 => "server",
        3 => "client",
        4 => "producer",
        5 => "consumer",
        _ => return None,
    };
    Some(name.into())
}

fn status(rec: &LogRecord) -> &str {
    let Some(status) = span(rec, "status") else {
        return "unset";
    };
    status.as_str().unwrap_or(match status.as_i64() {
        Some(1) => "ok",
        Some(2) => "error",
        _ => "unset",
    })
}

fn parent_span_id(rec: &LogRecord) -> Option<&str> {
    span(rec, "parent_id")
        .or_else(|| rec.attributes.get("parent_id"))
        .or_else(|| rec.attributes.get("span.parent_id"))
        .or_else(|| rec.attributes.get("parent_span_id"))
        .and_then(Value::as_str)
}

/// What a scan gives for each record.
#[derive(Clone, Debug)]
pub(super) enum Output {
    Column(Column),
    /// Something of one attribute.
    Json(super::json::Json),
}

impl Output {
    pub(super) fn column(&self) -> Option<Column> {
        match self {
            Self::Column(column) => Some(*column),
            Self::Json(_) => None,
        }
    }
}

pub(super) enum Cells {
    Int(Int64Builder),
    Bool(BooleanBuilder),
    Float(Float64Builder),
    Text(StringBuilder),
    Json(super::json::Documents),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Attributes {
    All,
    /// Those few that have a column, and those of [`Needs::keys`].
    Known,
    None,
}

/// What the columns need of a record. Scrubbing a whole one costs more than all
/// the rest of a scan.
struct Needs {
    attributes: Attributes,
    keys: Vec<String>,
    body: bool,
    definition: bool,
}

impl Needs {
    fn of(outputs: &[Output]) -> Self {
        let columns = || outputs.iter().filter_map(Output::column);
        let any = |wanted: &[Column]| columns().any(|column| wanted.contains(&column));
        let mut keys = Vec::new();
        for output in outputs {
            match output {
                Output::Json(json) => keys.extend(json.scrubbed_with().map(str::to_owned)),
                Output::Column(column) => keys.extend(column.attribute().map(str::to_owned)),
            }
        }
        let known = [
            Column::EndMs,
            Column::DurationMs,
            Column::Name,
            Column::Kind,
            Column::Status,
            Column::ParentSpanId,
            Column::VelaKey,
        ];
        let attributes = if any(&[Column::Attributes]) {
            Attributes::All
        } else if any(&known) || !keys.is_empty() {
            Attributes::Known
        } else {
            Attributes::None
        };
        Self {
            attributes,
            body: any(&[Column::Body, Column::Name]),
            definition: any(&[Column::Service, Column::Resource, Column::Scope])
                // A span tells that something was scrubbed.
                || attributes == Attributes::All
                || keys.iter().any(|key| key == SPAN),
            keys,
        }
    }

    fn copy(&self, rec: &LogRecord) -> LogRecord {
        let attributes = match self.attributes {
            Attributes::All => rec.attributes.clone(),
            Attributes::Known => {
                let mut known = known_attributes(&rec.attributes);
                for key in &self.keys {
                    if let Some(value) = rec.attributes.get(key) {
                        known.insert(key.clone(), value.clone());
                    }
                }
                known
            }
            Attributes::None => Map::new(),
        };
        LogRecord {
            time_unix_nano: rec.time_unix_nano,
            observed_time_unix_nano: rec.observed_time_unix_nano,
            received_unix_nano: rec.received_unix_nano,
            severity_number: rec.severity_number,
            severity_text: rec.severity_text.clone(),
            body: rec.body.as_ref().filter(|_| self.body).cloned(),
            attributes,
            trace_id: rec.trace_id.clone(),
            span_id: rec.span_id.clone(),
            event_name: rec.event_name.clone(),
            ..LogRecord::default()
        }
    }
}

/// The attributes that columns other than `attributes` read. Scrubbing does the
/// same to them without the others.
fn known_attributes(all: &Map<String, Value>) -> Map<String, Value> {
    let copy = |(key, value): (&String, &Value)| (key.clone(), value.clone());
    let mut known = Map::new();
    for key in [
        SPAN,
        "parent_id",
        "span.parent_id",
        "parent_span_id",
        "vela.key",
    ] {
        let Some((key, value)) = all.get_key_value(key) else {
            continue;
        };
        let value = match value {
            Value::Object(span) if key == SPAN => {
                let large = |key: &str| matches!(key, "events" | "links");
                Value::Object(span.iter().filter(|m| !large(m.0)).map(copy).collect())
            }
            other => other.clone(),
        };
        known.insert(key.clone(), value);
    }
    known
}

/// A definition, which many records in a row share, and what is left of it.
struct Scrubbed {
    of: Definition,
    clean: Definition,
    changes: Option<Box<Redaction>>,
}

/// Rows on their way into a [`RecordBatch`].
pub(super) struct Batch {
    schema: SchemaRef,
    pub(super) outputs: Arc<[Output]>,
    pub(super) cells: Vec<Cells>,
    /// Records have to be scrubbed first.
    pub(super) scrub: bool,
    /// Of this batch.
    pub(super) number: u64,
    pub(super) known: super::rows::Known,
    needs: Needs,
    definition: Option<Scrubbed>,
    pub(super) rows: usize,
    pub(super) bytes: usize,
}

fn empty(outputs: &[Output]) -> Vec<Cells> {
    let cells = outputs.iter().map(|output| match output {
        Output::Column(column) => match column.data_type() {
            DataType::Int64 => Cells::Int(Int64Builder::new()),
            DataType::Float64 => Cells::Float(Float64Builder::new()),
            DataType::Boolean => Cells::Bool(BooleanBuilder::new()),
            _ => Cells::Text(StringBuilder::new()),
        },
        Output::Json(_) => Cells::Json(Documents::default()),
    });
    cells.collect()
}

impl Batch {
    /// Drops rows of which only some cells were added.
    pub(super) fn clear(&mut self) {
        self.cells = empty(&self.outputs);
        (self.rows, self.bytes) = (0, 0);
        self.number += 1;
    }

    pub(super) fn new(schema: SchemaRef, outputs: &[Output], force_redact: bool) -> Self {
        let scrubbed = |output: &Output| output.column().is_none_or(Column::scrubbed);
        Self {
            schema,
            cells: empty(outputs),
            scrub: force_redact && outputs.iter().any(scrubbed),
            number: 0,
            known: super::rows::Known::default(),
            needs: Needs::of(outputs),
            definition: None,
            outputs: outputs.into(),
            rows: 0,
            bytes: 0,
        }
    }

    pub(super) fn push(&mut self, rec: &LogRecord, def: Option<&Definition>) {
        if !self.scrub {
            return self.append(rec, def);
        }
        let mut rec = self.needs.copy(rec);
        vela_core::diagnostics::scrub_record(&mut rec);
        let Some(def) = def.filter(|_| self.needs.definition) else {
            return self.append(&rec, None);
        };
        let known = self.definition.take().filter(|known| known.of == *def);
        let known = known.unwrap_or_else(|| {
            let mut clean = def.clone();
            Scrubbed {
                changes: vela_core::diagnostics::scrub_definition(&mut clean),
                of: def.clone(),
                clean,
            }
        });
        if let Some(changes) = &known.changes {
            changes.attach(&mut rec);
        }
        self.append(&rec, Some(&known.clean));
        self.definition = Some(known);
    }

    fn append(&mut self, rec: &LogRecord, def: Option<&Definition>) {
        for (output, cells) in self.outputs.iter().zip(&mut self.cells) {
            self.bytes += 8;
            let cell = match (output, &mut *cells) {
                (Output::Json(json), Cells::Json(documents)) => {
                    let value = rec.attributes.get(&json.key);
                    self.bytes += documents.push(value.map(|value| json.document(value)));
                    continue;
                }
                (Output::Column(column), _) => column.cell(rec, def),
                (Output::Json(_), _) => unreachable!("the builder has the type of the column"),
            };
            match (cells, cell) {
                (Cells::Int(cells), Cell::Int(value)) => cells.append_option(value),
                (Cells::Bool(cells), Cell::Bool(value)) => cells.append_value(value),
                (Cells::Float(cells), Cell::Float(value)) => cells.append_value(value),
                (Cells::Text(cells), Cell::Text(value)) => {
                    self.bytes += value.as_ref().map_or(0, |text| text.len());
                    cells.append_option(value);
                }
                _ => unreachable!("the builder has the type of the column"),
            }
        }
        self.rows += 1;
    }

    /// The rows so far. The next batch starts empty.
    pub(super) fn finish(&mut self) -> DfResult<RecordBatch> {
        let cells = self.outputs.iter().zip(&mut self.cells);
        let arrays = cells.map(|(output, cells)| -> DfResult<ArrayRef> {
            Ok(match (output, cells) {
                (_, Cells::Int(cells)) => Arc::new(cells.finish()),
                (_, Cells::Bool(cells)) => Arc::new(cells.finish()),
                (_, Cells::Float(cells)) => Arc::new(cells.finish()),
                (_, Cells::Text(cells)) => Arc::new(cells.finish()),
                (Output::Json(json), Cells::Json(documents)) => documents.finish(json)?,
                (Output::Column(_), Cells::Json(_)) => {
                    unreachable!("the builder has the type of the column")
                }
            })
        });
        let arrays = arrays.collect::<DfResult<Vec<_>>>()?;
        // `COUNT(*)` reads rows without columns.
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let schema = Arc::clone(&self.schema);
        let batch = RecordBatch::try_new_with_options(schema, arrays, &options)?;
        (self.rows, self.bytes) = (0, 0);
        self.number += 1;
        Ok(batch)
    }
}
