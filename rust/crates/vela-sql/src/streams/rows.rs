//! Fills a batch from the columns of a block. What a row shows is read off a
//! record that has only the members it depends on, so that it is the same as
//! that of the whole record, and once for all rows with the same members.

use super::columns::{Batch, Cell, Cells, Column, Output};
use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use vela_core::compact::{self, Compact, SPAN};
use vela_core::diagnostics::{scrub_definition, scrub_record};
use vela_core::{Definition, Line, LogRecord};
use vela_fs::compute::{Cells as Stored, Decoded, Member, Rows};

const NONE: u32 = u32::MAX;

/// The members that tell an output. `None` if it takes the whole record.
pub(super) fn members(output: &Output) -> Option<Vec<Member<'_>>> {
    Some(match output {
        Output::Column(column) => return column.members(),
        Output::Json(json) if json.is_alone() => vec![Member::Attribute(&json.key)],
        Output::Json(_) => return None,
    })
}

impl Column {
    pub(super) fn members(self) -> Option<Vec<Member<'static>>> {
        use Member::{Attribute, OfSpan};
        if let Some(name) = self.attribute() {
            return Some(vec![Attribute(name)]);
        }
        Some(match self {
            Self::TsMs | Self::TsNs => vec![Member::Time],
            Self::ReceivedNs => vec![Member::Received],
            Self::Service | Self::Resource | Self::Scope => vec![Member::Definition],
            Self::Level => vec![Member::Severity, Member::SeverityText],
            Self::EventName => vec![Member::Event],
            Self::TraceId => vec![Member::Trace],
            Self::SpanId => vec![Member::Span],
            Self::Body => vec![Member::Body],
            Self::Name => vec![Member::Body, OfSpan("name")],
            Self::Kind => vec![OfSpan("kind")],
            Self::Status => vec![OfSpan("status")],
            Self::ParentSpanId => vec![
                OfSpan("parent_id"),
                Attribute("parent_id"),
                Attribute("span.parent_id"),
                Attribute("parent_span_id"),
            ],
            Self::VelaKey => vec![Attribute(vela_core::VELA_KEY_ATTR)],
            Self::DurationMs => vec![
                Member::Time,
                Member::Compact,
                OfSpan("duration_ms"),
                OfSpan("start_unix_nano"),
                OfSpan("end_unix_nano"),
            ],
            Self::EndMs => {
                let mut members = Self::DurationMs.members()?;
                members.push(OfSpan("end_ms"));
                members
            }
            _ => return None,
        })
    }
}

/// Members of the rows of a block that are in memory.
struct Partial<'r> {
    rows: &'r Rows<'r>,
    members: Vec<(Member<'r>, Option<Stored<'r>>)>,
}

impl<'r> Partial<'r> {
    fn new(rows: &'r Rows<'r>, members: &[Member<'r>]) -> Self {
        let cells = members.iter().map(|&member| (member, rows.cells(member)));
        Self {
            rows,
            members: cells.collect(),
        }
    }

    /// A record with nothing but these members.
    fn record(&self, row: u32) -> io::Result<LogRecord> {
        let mut rec = LogRecord::default();
        let mut span = serde_json::Map::new();
        let mut mask = 0;
        for (member, cells) in &self.members {
            let number = || self.rows.numbers(*member)(row);
            match member {
                Member::Time => rec.time_unix_nano = number(),
                Member::Received => rec.received_unix_nano = number().unwrap_or_default(),
                Member::Severity => rec.severity_number = number().map(|number| number as u8),
                Member::Compact => mask = number().unwrap_or_default() as u32,
                Member::Definition | Member::IsSpan => {}
                _ => {
                    let value = match cells {
                        Some(cells) => cells.get(row as usize)?,
                        None => None,
                    };
                    let text = |value: Option<Decoded<'_>>| {
                        Some(match value?.json() {
                            serde_json::Value::String(text) => text,
                            other => other.to_string(),
                        })
                    };
                    match member {
                        Member::Event if value.is_none() && self.rows.implied_events()(row) => {
                            rec.event_name = Some(SPAN.into());
                        }
                        Member::Event => rec.event_name = text(value),
                        Member::SeverityText => rec.severity_text = text(value),
                        Member::Trace => rec.trace_id = text(value),
                        Member::Span => rec.span_id = text(value),
                        Member::Body => {
                            rec.body = value.map(Decoded::json).filter(|body| !body.is_null());
                        }
                        Member::Attribute(name) => {
                            if let Some(value) = value {
                                rec.attributes.insert((*name).to_owned(), value.json());
                            }
                        }
                        Member::OfSpan(name) => {
                            if let Some(value) = value {
                                span.insert((*name).to_owned(), value.json());
                            }
                        }
                        _ => unreachable!("not a cell"),
                    }
                }
            }
        }
        let left_out = Compact {
            received: 0,
            mask: mask & (compact::START | compact::DURATION),
            rewritten: None,
        };
        if left_out.mask != 0 {
            compact::restore(left_out, rec.time_unix_nano, None, 0, Some(&mut span))
                .map_err(io::Error::other)?;
        }
        if !span.is_empty() {
            rec.attributes.insert(SPAN.into(), span.into());
        }
        Ok(rec)
    }

    /// Puts rows with equal members into groups. Gives the group of each row
    /// and a row of each group.
    fn groups(&self) -> (Vec<u32>, Vec<u32>) {
        let all = self.rows.all();
        let implied = self.rows.implied_events();
        let mut groups: Option<Vec<u32>> = None;
        for (member, cells) in &self.members {
            let codes = match member {
                Member::Severity => {
                    let number = self.rows.numbers(*member);
                    let code = |&row: &u32| number(row).map_or(0, |number| number as u32 + 1);
                    all.iter().map(code).collect()
                }
                Member::Definition => {
                    let definition = self.rows.definition();
                    let code = |&row: &u32| definition(row).map_or(0, |(number, _)| number + 1);
                    all.iter().map(code).collect()
                }
                _ => {
                    let none = || vec![0; all.len()];
                    let mut codes = cells.as_ref().map_or_else(none, |cells| cells.codes(all));
                    if *member == Member::Event {
                        for (code, &row) in codes.iter_mut().zip(all) {
                            if *code == 0 && implied(row) {
                                *code = NONE;
                            }
                        }
                    }
                    codes
                }
            };
            groups = Some(match groups {
                None => codes,
                Some(mut groups) => {
                    let mut pairs = HashMap::new();
                    for (group, code) in groups.iter_mut().zip(codes) {
                        let next = pairs.len() as u32;
                        *group = *pairs.entry((*group, code)).or_insert(next);
                    }
                    groups
                }
            });
        }
        let mut groups = groups.unwrap_or_else(|| vec![0; all.len()]);
        let mut firsts = Vec::new();
        let mut small = vec![NONE; all.len() + 2];
        let mut large = HashMap::new();
        for (group, &row) in groups.iter_mut().zip(all) {
            let number = match small.get_mut(*group as usize) {
                Some(number) => number,
                None => large.entry(*group).or_insert(NONE),
            };
            if *number == NONE {
                *number = firsts.len() as u32;
                firsts.push(row);
            }
            *group = *number;
        }
        (groups, firsts)
    }
}

/// Those of the rows whose record passes `test`, which sees only `members`.
pub(super) fn matching(
    rows: &Rows<'_>,
    members: &[Member<'_>],
    mut from: Vec<u32>,
    test: impl Fn(&LogRecord) -> bool,
) -> io::Result<Vec<u32>> {
    let partial = Partial::new(rows, members);
    let (groups, firsts) = partial.groups();
    let mut known = vec![None; firsts.len()];
    let mut groups = rows.all().iter().zip(groups);
    let mut result = Ok(());
    from.retain(|row| {
        let (_, group) = (groups.find(|(own, _)| *own == row)).expect("one of the rows");
        *known[group as usize].get_or_insert_with(|| {
            let holds = partial.record(firsts[group as usize]).map(|rec| test(&rec));
            holds.unwrap_or_else(|error| {
                result = Err(error);
                false
            })
        })
    });
    result.map(|()| from)
}

/// Definitions as the query sees them, by the line that has them.
#[derive(Default)]
pub(super) struct Known(HashMap<String, Option<Arc<Definition>>>);

impl Known {
    fn get(&mut self, line: &str, scrub: bool) -> Option<Arc<Definition>> {
        const MOST: usize = 256;
        if let Some(known) = self.0.get(line) {
            return known.clone();
        }
        if self.0.len() >= MOST {
            self.0.clear();
        }
        let definition = match vela_core::classify(line) {
            Some(Line::Definition(_, mut definition)) => {
                if scrub {
                    scrub_definition(&mut definition);
                }
                Some(Arc::new(definition))
            }
            _ => None,
        };
        self.0.insert(line.to_owned(), definition.clone());
        definition
    }
}

/// What a group shows.
#[derive(Clone)]
enum Shown {
    Text(Option<String>),
    /// With its number in a batch.
    Document(Option<String>, Option<(u64, u32)>),
}

enum How {
    /// Numbers that need no record.
    Number(Column),
    /// Texts as the store has them.
    Stored,
    Groups(Vec<u32>, Vec<u32>, Vec<Option<Shown>>),
    Each,
}

struct Source<'r> {
    output: Output,
    partial: Partial<'r>,
    how: How,
}

/// The outputs of the rows of a block.
pub(super) struct Sources<'r> {
    rows: &'r Rows<'r>,
    sources: Vec<Source<'r>>,
}

impl<'r> Sources<'r> {
    /// All `members` of the outputs are in memory.
    pub(super) fn new(rows: &'r Rows<'r>, outputs: &'r [Output], scrub: bool) -> Self {
        let source = |output: &'r Output| {
            let partial = Partial::new(rows, &members(output).unwrap_or_default());
            let how = match output {
                Output::Column(column @ (Column::TsMs | Column::TsNs | Column::ReceivedNs)) => {
                    How::Number(*column)
                }
                Output::Column(Column::TraceId | Column::SpanId) => How::Stored,
                Output::Column(Column::Body) if !scrub => How::Stored,
                Output::Column(Column::DurationMs | Column::EndMs) => How::Each,
                _ => {
                    let (groups, firsts) = partial.groups();
                    if firsts.len() * 2 > groups.len() && groups.len() > 2 {
                        How::Each
                    } else {
                        let shown = vec![None; firsts.len()];
                        How::Groups(groups, firsts, shown)
                    }
                }
            };
            Source {
                output: output.clone(),
                partial,
                how,
            }
        };
        Self {
            rows,
            sources: outputs.iter().map(source).collect(),
        }
    }

    /// Adds these of the rows to a batch.
    pub(super) fn append(&mut self, batch: &mut Batch, at: Range<usize>) -> io::Result<()> {
        let rows = &self.rows.all()[at.clone()];
        batch.rows += rows.len();
        batch.bytes += 8 * rows.len() * self.sources.len();
        let mut writer = Writer {
            scrub: batch.scrub,
            number: batch.number,
            known: &mut batch.known,
            bytes: &mut batch.bytes,
        };
        for (source, cells) in self.sources.iter_mut().zip(&mut batch.cells) {
            let Source {
                output,
                partial,
                how,
            } = source;
            match how {
                How::Number(column) => {
                    let Cells::Int(cells) = cells else {
                        unreachable!("the builder has the type of the column")
                    };
                    let numbers = partial.rows.numbers(partial.members[0].0);
                    let unit = if *column == Column::TsMs {
                        1_000_000
                    } else {
                        1
                    };
                    for &row in rows {
                        cells.append_value((numbers(row).unwrap_or(0) / unit).cast_signed());
                    }
                }
                How::Stored => {
                    for &row in rows {
                        writer.stored(output, partial, row, cells)?;
                    }
                }
                How::Each => {
                    for &row in rows {
                        let shown = writer.show(output, partial, row, cells)?;
                        if let Some(mut shown) = shown {
                            writer.write(&mut shown, cells);
                        }
                    }
                }
                How::Groups(groups, firsts, known) => {
                    for &group in &groups[at.clone()] {
                        let shown = &mut known[group as usize];
                        if shown.is_none() {
                            let row = firsts[group as usize];
                            *shown = writer.show(output, partial, row, cells)?;
                        }
                        if let Some(shown) = shown {
                            writer.write(shown, cells);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

struct Writer<'b> {
    scrub: bool,
    /// Of the batch.
    number: u64,
    known: &'b mut Known,
    bytes: &'b mut usize,
}

impl Writer<'_> {
    fn stored(
        &mut self,
        output: &Output,
        partial: &Partial<'_>,
        row: u32,
        cells: &mut Cells,
    ) -> io::Result<()> {
        let value = match &partial.members[0].1 {
            Some(stored) => stored.get(row as usize)?,
            None => None,
        };
        if let (Some(Decoded::Text(text)), Cells::Text(cells)) = (&value, &mut *cells) {
            *self.bytes += text.len();
            cells.append_value(text);
        } else if let Some(mut shown) = self.show(output, partial, row, cells)? {
            self.write(&mut shown, cells);
        }
        Ok(())
    }

    /// What a row shows. A number is written at once.
    fn show(
        &mut self,
        output: &Output,
        partial: &Partial<'_>,
        row: u32,
        cells: &mut Cells,
    ) -> io::Result<Option<Shown>> {
        let mut rec = partial.record(row)?;
        if self.scrub {
            scrub_record(&mut rec);
        }
        let column = match output {
            Output::Column(column) => *column,
            Output::Json(json) => {
                let value = rec.attributes.get(&json.key);
                let document = value.map(|value| json.document(value));
                return Ok(Some(Shown::Document(document, None)));
            }
        };
        let mut definition = None;
        if partial.members[0].0 == Member::Definition
            && let Some((_, line)) = partial.rows.definition()(row)
        {
            definition = self.known.get(line, self.scrub);
        }
        match (column.cell(&rec, definition.as_deref()), cells) {
            (Cell::Text(text), _) => {
                return Ok(Some(Shown::Text(text.map(std::borrow::Cow::into_owned))));
            }
            (Cell::Int(value), Cells::Int(cells)) => cells.append_option(value),
            (Cell::Bool(value), Cells::Bool(cells)) => cells.append_value(value),
            (Cell::Float(value), Cells::Float(cells)) => cells.append_value(value),
            _ => unreachable!("the builder has the type of the column"),
        }
        Ok(None)
    }

    fn write(&mut self, shown: &mut Shown, cells: &mut Cells) {
        match (shown, cells) {
            (Shown::Text(text), Cells::Text(cells)) => {
                *self.bytes += text.as_ref().map_or(0, String::len);
                cells.append_option(text.as_deref());
            }
            (Shown::Document(None, _), Cells::Json(documents)) => documents.repeat(0),
            (Shown::Document(Some(text), at), Cells::Json(documents)) => {
                let number = match at {
                    Some((batch, number)) if *batch == self.number => *number,
                    _ => {
                        *self.bytes += text.len();
                        let number = documents.add(text.clone());
                        *at = Some((self.number, number));
                        number
                    }
                };
                documents.repeat(number);
            }
            _ => unreachable!("the builder has the type of the column"),
        }
    }
}
