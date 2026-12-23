//! The lines of one block as columns.
//!
//! A record in the form that writers use is taken apart into the exact pieces
//! of its text, so putting them together again gives the same bytes. Any other
//! line is kept as it is: definitions, epochs, and rare or older records.

use super::damaged;
use super::pack::{
    Sink, Source, bits, numbers, read_bits, read_numbers, read_set_bits, unzigzag, zigzag,
};
use super::text::{Texts, read_texts, texts};
use crate::raw::fold::Map;
use std::io;

/// Attributes with a column of their own in one block.
const MAX_COLUMNS: usize = 64;
/// An attribute gets one when at least one in so many records has it.
const RARE: usize = 4;
/// Bodies of records from this severity number on have a column of their own:
/// many queries need no others.
const SEVERE: u64 = 17;

/// The object whose members are stored as if they were attributes.
pub(crate) const SPAN: &str = "otel.span";

/// What a column holds. The order is that of the chunks in a block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum Part {
    /// Which lines are kept as they are, and those.
    Other = 0,
    /// Bytes of each line, with its end.
    Lengths,
    /// The effective time of each record.
    Time,
    /// Where it comes from.
    Source,
    Observed,
    Received,
    Compact,
    Rewritten,
    Redaction,
    Severity,
    SeverityText,
    /// Which of the next two columns has the body of each record.
    BodyPlace,
    /// Bodies of records without a severity number of [`SEVERE`] or more.
    Body,
    /// All other bodies.
    SevereBody,
    Dropped,
    Trace,
    Span,
    Flags,
    Event,
    Definition,
    ServiceId,
    /// Which records have an [`SPAN`] object.
    HasSpan,
    /// Attributes without a column of their own.
    Rest,
    /// Attributes and members of the span object, by the position of their
    /// name.
    Attribute,
}

impl Part {
    pub(crate) fn from_number(number: u8) -> Option<Self> {
        const ALL: [Part; 24] = [
            Part::Other,
            Part::Lengths,
            Part::Time,
            Part::Source,
            Part::Observed,
            Part::Received,
            Part::Compact,
            Part::Rewritten,
            Part::Redaction,
            Part::Severity,
            Part::SeverityText,
            Part::BodyPlace,
            Part::Body,
            Part::SevereBody,
            Part::Dropped,
            Part::Trace,
            Part::Span,
            Part::Flags,
            Part::Event,
            Part::Definition,
            Part::ServiceId,
            Part::HasSpan,
            Part::Rest,
            Part::Attribute,
        ];
        ALL.get(usize::from(number)).copied()
    }
    pub(crate) fn is_body(self) -> bool {
        matches!(self, Self::Body | Self::SevereBody)
    }
}

/// A column of a block: what it holds, and the name of an attribute.
pub(crate) type ColumnId = (Part, u32);

/// The name of an attribute, or of a member of the span object.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Name {
    pub(crate) span: bool,
    pub(crate) text: Box<str>,
}

/// The names of a segment.
#[derive(Debug, Default)]
pub(crate) struct Names {
    pub(crate) all: Vec<Name>,
    known: [Map<Box<str>, u32>; 2],
}
impl Names {
    pub(crate) fn number(&mut self, span: bool, text: &str) -> u32 {
        let known = &mut self.known[usize::from(span)];
        if let Some(&number) = known.get(text) {
            return number;
        }
        let number = self.all.len() as u32;
        known.insert(text.into(), number);
        self.all.push(Name {
            span,
            text: text.into(),
        });
        number
    }
}

type Number = fn(&Record<'_>) -> Option<u64>;

/// A JSON value in the exact text of its line.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Value<'a> {
    /// Text without any escape, and without its quotes.
    Text(&'a [u8]),
    Int(i64),
    Bool(bool),
    /// A number that is no [`Value::Int`].
    Float(&'a [u8]),
    /// Anything else: text with escapes, objects, lists and null.
    Json(&'a [u8]),
}

impl Value<'_> {
    fn kind(self) -> u8 {
        match self {
            Self::Text(_) => 0,
            Self::Int(_) => 1,
            Self::Bool(false) => 2,
            Self::Bool(true) => 3,
            Self::Float(_) => 4,
            Self::Json(_) => 5,
        }
    }
    fn write(self, out: &mut Vec<u8>) {
        match self {
            Self::Text(text) => {
                out.push(b'"');
                out.extend(text);
                out.push(b'"');
            }
            Self::Int(n) => write_int(out, n),
            Self::Bool(b) => out.extend(if b { &b"true"[..] } else { b"false" }),
            Self::Float(text) | Self::Json(text) => out.extend(text),
        }
    }
}

fn write_number(out: &mut Vec<u8>, number: u64) {
    let mut digits = [b'0'; 20];
    let start = super::text::decimal_digits(&mut digits, number);
    out.extend(&digits[start..]);
}
fn write_int(out: &mut Vec<u8>, number: i64) {
    if number < 0 {
        out.push(b'-');
    }
    write_number(out, number.unsigned_abs());
}

// Taking a line apart.

struct Scanner<'a> {
    line: &'a [u8],
    at: usize,
}
impl<'a> Scanner<'a> {
    fn literal(&mut self, text: &[u8]) -> bool {
        let found = self.line[self.at..].starts_with(text);
        self.at += if found { text.len() } else { 0 };
        found
    }
    fn peek(&self) -> Option<u8> {
        self.line.get(self.at).copied()
    }
    /// A number as [`write_number`] writes it.
    fn number(&mut self) -> Option<u64> {
        let start = self.at;
        let mut number = 0_u64;
        while let Some(digit @ b'0'..=b'9') = self.peek() {
            number = number
                .checked_mul(10)?
                .checked_add(u64::from(digit - b'0'))?;
            self.at += 1;
        }
        let digits = &self.line[start..self.at];
        (!digits.is_empty() && (digits.len() == 1 || digits[0] != b'0')).then_some(number)
    }
    /// The text of a string, whose first quote was read, and whether it has
    /// escapes.
    fn string(&mut self) -> Option<(&'a [u8], bool)> {
        let start = self.at;
        let mut escapes = false;
        loop {
            let found = memchr::memchr2(b'"', b'\\', &self.line[self.at..])?;
            self.at += found + 1;
            if self.line[self.at - 1] == b'"' {
                return Some((&self.line[start..self.at - 1], escapes));
            }
            escapes = true;
            self.at += 1;
            if self.at > self.line.len() {
                return None;
            }
        }
    }
    fn plain_string(&mut self) -> Option<&'a [u8]> {
        if !self.literal(b"\"") {
            return None;
        }
        self.string()
            .and_then(|(text, escapes)| (!escapes).then_some(text))
    }
    /// A member name with its colon.
    fn name(&mut self) -> Option<&'a str> {
        let name = self.plain_string()?;
        if !self.literal(b":") {
            return None;
        }
        std::str::from_utf8(name).ok()
    }
    fn value(&mut self) -> Option<Value<'a>> {
        let start = self.at;
        match self.peek()? {
            b'"' => {
                self.at += 1;
                let (text, escapes) = self.string()?;
                Some(if escapes {
                    Value::Json(&self.line[start..self.at])
                } else {
                    Value::Text(text)
                })
            }
            b'{' | b'[' => {
                let mut depth = 0;
                loop {
                    let byte = self.peek()?;
                    self.at += 1;
                    match byte {
                        b'{' | b'[' => depth += 1,
                        b'}' | b']' => depth -= 1,
                        b'"' => {
                            self.string()?;
                        }
                        _ => {}
                    }
                    if depth == 0 {
                        return Some(Value::Json(&self.line[start..self.at]));
                    }
                }
            }
            _ => {
                let len = self.line[start..]
                    .iter()
                    .position(|b| matches!(b, b',' | b'}' | b']'))?;
                self.at += len;
                let text = &self.line[start..self.at];
                Some(match text {
                    b"true" => Value::Bool(true),
                    b"false" => Value::Bool(false),
                    [b'-' | b'0'..=b'9', ..] => int(text).map_or(Value::Float(text), Value::Int),
                    _ => Value::Json(text),
                })
            }
        }
    }
}

/// The number that [`write_int`] writes as `text`.
fn int(text: &[u8]) -> Option<i64> {
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    if digits.len() > 1 && digits[0] == b'0' || text == b"-0" {
        return None;
    }
    std::str::from_utf8(text).ok()?.parse().ok()
}

/// One record, taken apart.
#[derive(Debug, Default)]
struct Record<'a> {
    redaction: Option<&'a [u8]>,
    time: Option<u64>,
    observed: Option<u64>,
    received: u64,
    compact: Option<(u64, Option<u64>)>,
    severity: Option<u64>,
    severity_text: Option<&'a [u8]>,
    body: Option<Value<'a>>,
    dropped: Option<u64>,
    trace: Option<&'a [u8]>,
    span: Option<&'a [u8]>,
    flags: Option<u64>,
    event: Option<&'a [u8]>,
    definition: Option<u64>,
    service_id: Option<&'a [u8]>,
    has_span: bool,
}

/// Take `line`, without its end, apart. Attributes are added to `fields`.
/// Nothing unless the pieces make up the same line again.
fn record<'a>(line: &'a [u8], fields: &mut Vec<(bool, &'a str, Value<'a>)>) -> Option<Record<'a>> {
    let mut at = Scanner { line, at: 0 };
    let mut out = Record::default();
    let mut first = true;
    // Match each complete member prefix with one constant comparison.
    macro_rules! member {
        ($name:literal) => {{
            let found = if first {
                at.literal(concat!("\"", $name, "\":").as_bytes())
            } else {
                at.literal(concat!(",\"", $name, "\":").as_bytes())
            };
            first &= !found;
            found
        }};
    }
    if !at.literal(b"{") {
        return None;
    }
    if member!("redaction") {
        let Value::Json(text) = at.value()? else {
            return None;
        };
        out.redaction = Some(text);
    }
    if member!("time_unix_nano") {
        out.time = Some(at.number()?);
    }
    if member!("observed_time_unix_nano") {
        out.observed = Some(at.number()?);
    }
    if member!("received_unix_nano") {
        out.received = at.number()?;
    } else if member!("vela_c") && at.literal(b"[") {
        out.received = at.number()?;
        if !at.literal(b",") {
            return None;
        }
        let mask = at.number()?;
        let rewritten = if at.literal(b",") {
            Some(at.number()?)
        } else {
            None
        };
        if !at.literal(b"]") {
            return None;
        }
        out.compact = Some((mask, rewritten));
    } else {
        return None;
    }
    if member!("severity_number") {
        out.severity = Some(at.number()?);
    }
    if member!("severity_text") {
        out.severity_text = Some(at.plain_string()?);
    }
    if member!("body") {
        out.body = Some(at.value()?);
    }
    if member!("attributes") {
        out.has_span = attributes(&mut at, false, fields)?;
    }
    if member!("dropped_attributes_count") {
        out.dropped = Some(at.number()?);
    }
    if member!("trace_id") {
        out.trace = Some(at.plain_string()?);
    }
    if member!("span_id") {
        out.span = Some(at.plain_string()?);
    }
    if member!("flags") {
        out.flags = Some(at.number()?);
    }
    if member!("event_name") {
        out.event = Some(at.plain_string()?);
    }
    if member!("res") {
        out.definition = Some(at.number()?);
    }
    if member!("vela_service_id") {
        out.service_id = Some(at.plain_string()?);
    }
    (!first && at.literal(b"}") && at.at == line.len()).then_some(out)
}

/// The members of an object, whose names have to be in order. Returns whether
/// one was the span object.
fn attributes<'a>(
    at: &mut Scanner<'a>,
    span: bool,
    fields: &mut Vec<(bool, &'a str, Value<'a>)>,
) -> Option<bool> {
    if !at.literal(b"{") {
        return None;
    }
    if at.literal(b"}") {
        // Only a span object is written when it is empty.
        return span.then_some(false);
    }
    let mut last: Option<&str> = None;
    let mut has_span = false;
    loop {
        let name = at.name()?;
        if last.is_some_and(|last| last >= name) {
            return None;
        }
        last = Some(name);
        if !span && name == SPAN {
            // The members of any other value could not be told from its text.
            if at.peek() != Some(b'{') {
                return None;
            }
            attributes(at, true, fields)?;
            has_span = true;
        } else {
            fields.push((span, name, at.value()?));
        }
        if at.literal(b"}") {
            return Some(has_span);
        }
        if !at.literal(b",") {
            return None;
        }
    }
}

/// The effective time, as `LogRecord::effective_unix_nano`. A compact line
/// leaves the observed time out only when it has a time above zero.
fn effective(time: Option<u64>, observed: Option<u64>, received: u64) -> u64 {
    time.filter(|&t| t > 0)
        .or(observed.filter(|&t| t > 0))
        .unwrap_or(received)
}

// Storing the columns of a block.

/// Optional numbers: which rows have one, and those.
fn optional(all: impl Iterator<Item = Option<u64>>, base: Option<&[u64]>) -> Vec<Vec<u8>> {
    let mut out = Sink::default();
    let all: Vec<_> = all.collect();
    let there: Vec<bool> = all.iter().map(Option::is_some).collect();
    bits(&mut out, &there);
    let base: Option<Vec<u64>> = base.map(|base| pick(base, &there));
    let all: Vec<u64> = all.into_iter().flatten().collect();
    numbers(&mut out, &all, base.as_deref());
    out.into_streams()
}
fn pick<T: Copy>(all: &[T], there: &[bool]) -> Vec<T> {
    let pairs = all.iter().zip(there);
    pairs
        .filter(|(_, there)| **there)
        .map(|(&v, _)| v)
        .collect()
}

fn optional_texts<'a>(all: impl Iterator<Item = Option<&'a [u8]>>) -> Vec<Vec<u8>> {
    let mut out = Sink::default();
    let all: Vec<_> = all.collect();
    let there: Vec<bool> = all.iter().map(Option::is_some).collect();
    bits(&mut out, &there);
    let all: Vec<&[u8]> = all.into_iter().flatten().collect();
    texts(&mut out, &all);
    out.into_streams()
}

/// The texts of the values of some kinds.
fn texts_of<'a>(all: &[Value<'a>], kinds: &[u8]) -> Vec<&'a [u8]> {
    let wanted = all.iter().filter(|value| kinds.contains(&value.kind()));
    wanted
        .map(|value| match *value {
            Value::Text(text) | Value::Float(text) | Value::Json(text) => text,
            Value::Int(_) | Value::Bool(_) => &[],
        })
        .collect()
}

/// Values of any kind. With `times`, texts can be numbers near those.
fn values(out: &mut Sink, all: &[Value<'_>], times: Option<&[u64]>) {
    let kinds: Vec<u8> = all.iter().map(|value| value.kind()).collect();
    if let Some(&kind) = kinds.first()
        && kinds.iter().all(|&other| other == kind)
    {
        out.byte(kind);
    } else {
        out.byte(u8::MAX);
        out.blob(kinds.clone());
    }
    if kinds.contains(&0) {
        let plain = texts_of(all, &[0]);
        let near = times
            .filter(|_| plain.len() == all.len())
            .and_then(|times| {
                let parse = |text: &&[u8]| {
                    let mut at = Scanner { line: text, at: 0 };
                    at.number().filter(|_| at.at == text.len())
                };
                Some((times, plain.iter().map(parse).collect::<Option<Vec<_>>>()?))
            });
        if let Some((times, near)) = near {
            out.byte(1);
            numbers(out, &near, Some(times));
        } else {
            out.byte(0);
            texts(out, &plain);
        }
    }
    if kinds.contains(&1) {
        let ints: Vec<u64> = all
            .iter()
            .filter_map(|value| match *value {
                Value::Int(n) => Some(zigzag(n)),
                _ => None,
            })
            .collect();
        numbers(out, &ints, None);
    }
    if kinds.iter().any(|&kind| kind >= 4) {
        texts(out, &texts_of(all, &[4, 5]));
    }
}

/// One column, not compressed yet.
pub(crate) struct Encoded {
    pub(crate) id: ColumnId,
    pub(crate) streams: Vec<Vec<u8>>,
}

/// Whether a member of the span object is stored as a distance in time.
fn near_time(span: bool, name: &str) -> bool {
    span && matches!(name, "end_unix_nano" | "start_unix_nano")
}

/// The columns of `text`, which are whole lines. A column whose records all
/// lack the member is left out.
pub(crate) fn encode(
    text: &[u8],
    lines: usize,
    names: &mut Names,
    definition: &mut impl FnMut(&[u8]) -> Option<u32>,
) -> Vec<Encoded> {
    let mut lengths = Vec::new();
    let mut is_other = Vec::new();
    let mut others: Vec<&[u8]> = Vec::new();
    let mut references = Vec::new();
    let mut records: Vec<Record<'_>> = Vec::with_capacity(lines);
    // Give dense columns room to finish without repeatedly copying the
    // same values. Cap all speculative space together at one input block.
    let mut spare = text.len() / size_of::<(u32, Value<'_>)>();
    let mut attributes: Map<(bool, &str), Vec<(u32, Value<'_>)>> = Map::default();
    let mut fields = Vec::new();
    let mut start = 0;
    let ends = memchr::memchr_iter(b'\n', text).map(|i| i + 1);
    for end in ends.chain(std::iter::once(text.len())) {
        let line = &text[start..end];
        start = end;
        if line.is_empty() {
            break;
        }
        lengths.push(line.len() as u64);
        fields.clear();
        let whole = line.strip_suffix(b"\n").unwrap_or(line);
        let parsed = (whole.len() < line.len())
            .then(|| record(whole, &mut fields))
            .flatten();
        is_other.push(parsed.is_none());
        if let Some(record) = parsed {
            let row = records.len() as u32;
            records.push(record);
            for &(span, name, value) in &fields {
                let column = attributes.entry((span, name)).or_default();
                if column.len() == 128 && row < 256 {
                    let remaining = lines.saturating_sub(column.len());
                    if remaining <= spare {
                        spare -= remaining;
                        column.reserve_exact(remaining);
                    }
                }
                column.push((row, value));
            }
        } else {
            let known = definition(whole);
            references.push(known.map(u64::from));
            if known.is_none() {
                others.push(line);
            }
        }
    }

    let mut out: Vec<Encoded> = Vec::new();
    let mut add = |part: Part, name: u32, streams| {
        out.push(Encoded {
            id: (part, name),
            streams,
        });
    };
    if !references.is_empty() {
        let mut sink = Sink::default();
        bits(&mut sink, &is_other);
        let known: Vec<bool> = references.iter().map(Option::is_some).collect();
        bits(&mut sink, &known);
        let known: Vec<u64> = references.iter().flatten().copied().collect();
        numbers(&mut sink, &known, None);
        texts(&mut sink, &others);
        add(Part::Other, 0, sink.into_streams());
    }
    let mut sink = Sink::default();
    numbers(&mut sink, &lengths, None);
    add(Part::Lengths, 0, sink.into_streams());
    if records.is_empty() {
        return out;
    }

    let times: Vec<u64> = records
        .iter()
        .map(|r| effective(r.time, r.observed, r.received))
        .collect();
    let mut sink = Sink::default();
    numbers(&mut sink, &times, None);
    add(Part::Time, 0, sink.into_streams());
    // 0: no time, 1: the effective time, 2: a time of zero.
    let source = |r: &Record<'_>| match r.time {
        None => 0,
        Some(0) => 2,
        Some(_) => 1,
    };
    let sources: Vec<u64> = records.iter().map(source).collect();
    if sources.iter().any(|&source| source != 1) {
        let mut sink = Sink::default();
        numbers(&mut sink, &sources, None);
        add(Part::Source, 0, sink.into_streams());
    }
    let mut sink = Sink::default();
    let received: Vec<u64> = records.iter().map(|r| r.received).collect();
    numbers(&mut sink, &received, Some(&times));
    add(Part::Received, 0, sink.into_streams());

    let optional_numbers: [(Part, Number); 7] = [
        (Part::Observed, |r| r.observed),
        (Part::Compact, |r| r.compact.map(|c| c.0)),
        (Part::Rewritten, |r| r.compact.and_then(|c| c.1)),
        (Part::Severity, |r| r.severity),
        (Part::Dropped, |r| r.dropped),
        (Part::Flags, |r| r.flags),
        (Part::Definition, |r| r.definition),
    ];
    for (part, get) in optional_numbers {
        if records.iter().any(|r| get(r).is_some()) {
            let base = (part == Part::Observed).then_some(&times[..]);
            add(part, 0, optional(records.iter().map(get), base));
        }
    }
    macro_rules! optional_text {
        ($($part:ident $field:ident),*) => {$(
            if records.iter().any(|r| r.$field.is_some()) {
                add(Part::$part, 0, optional_texts(records.iter().map(|r| r.$field)));
            }
        )*};
    }
    optional_text!(
        Redaction redaction,
        SeverityText severity_text,
        Trace trace,
        Span span,
        Event event,
        ServiceId service_id
    );
    let mut bodies = [Vec::new(), Vec::new()];
    let mut severe = Vec::new();
    for record in &records {
        if let Some(body) = record.body {
            let is_severe = record.severity.is_some_and(|number| number >= SEVERE);
            severe.push(is_severe);
            bodies[usize::from(is_severe)].push(body);
        }
    }
    if !severe.is_empty() {
        let mut sink = Sink::default();
        let there: Vec<bool> = records.iter().map(|r| r.body.is_some()).collect();
        bits(&mut sink, &there);
        bits(&mut sink, &severe);
        add(Part::BodyPlace, 0, sink.into_streams());
    }
    for (part, bodies) in [Part::Body, Part::SevereBody].into_iter().zip(bodies) {
        if !bodies.is_empty() {
            let mut sink = Sink::default();
            values(&mut sink, &bodies, None);
            add(part, 0, sink.into_streams());
        }
    }
    if records.iter().any(|r| r.has_span) {
        let mut sink = Sink::default();
        let there: Vec<bool> = records.iter().map(|r| r.has_span).collect();
        bits(&mut sink, &there);
        add(Part::HasSpan, 0, sink.into_streams());
    }

    // The most frequent attributes get columns, in an order that does not
    // depend on hashing.
    let mut attributes: Vec<_> = attributes.into_iter().collect();
    attributes.sort_unstable_by_key(|(name, rows)| (std::cmp::Reverse(rows.len()), *name));
    let own = attributes
        .iter()
        .take(MAX_COLUMNS)
        .take_while(|(_, rows)| rows.len() * RARE >= records.len())
        .count();
    let rest = attributes.split_off(own);
    for ((span, name), rows) in attributes {
        let mut there = vec![false; records.len()];
        for &(row, _) in &rows {
            there[row as usize] = true;
        }
        let mut sink = Sink::default();
        bits(&mut sink, &there);
        let all: Vec<Value<'_>> = rows.iter().map(|row| row.1).collect();
        let near = near_time(span, name).then(|| pick(&times, &there));
        values(&mut sink, &all, near.as_deref());
        add(
            Part::Attribute,
            names.number(span, name),
            sink.into_streams(),
        );
    }
    if !rest.is_empty() {
        // Name by name, as the values of one resemble each other.
        let mut sink = Sink::default();
        sink.number(rest.len() as u64);
        let mut all = Vec::new();
        let mut gaps = Vec::new();
        for ((span, name), rows) in &rest {
            sink.number(u64::from(names.number(*span, name)));
            sink.number(rows.len() as u64);
            let mut next = 0;
            for &(row, value) in rows {
                gaps.push(u64::from(row - next));
                next = row + 1;
                all.push(value);
            }
        }
        numbers(&mut sink, &gaps, None);
        values(&mut sink, &all, None);
        add(Part::Rest, 0, sink.into_streams());
    }
    out.sort_by_key(|column| column.id);
    out
}

// Reading columns.

/// Which rows have a value, and where it is among the values.
#[derive(Debug, Clone)]
pub(crate) enum Places {
    All,
    Some(Vec<u32>),
}
const NOWHERE: u32 = u32::MAX;
impl Places {
    /// Values `first` and following belong to these rows of `count`.
    pub(crate) fn of(count: usize, rows: &[u32], first: usize) -> Self {
        let mut places = vec![NOWHERE; count];
        for (&row, place) in rows.iter().zip(first as u32..) {
            places[row as usize] = place;
        }
        Self::Some(places)
    }
    fn read(input: &mut Source<'_>, rows: usize) -> io::Result<(Self, usize)> {
        // Each byte gives eight offsets relative to the first value it
        // describes. The last byte can have padding, which is ignored.
        const OFFSETS: [[u32; 8]; 256] = {
            let mut table = [[NOWHERE; 8]; 256];
            let mut byte = 0;
            while byte < 256 {
                let mut bit = 0;
                let mut at = 0;
                while bit < 8 {
                    if byte & (1 << bit) != 0 {
                        table[byte][bit] = at;
                        at += 1;
                    }
                    bit += 1;
                }
                byte += 1;
            }
            table
        };
        input.charge(rows)?;
        let bytes = match input.byte()? {
            1 => return Ok((Self::All, rows)),
            0 if rows == 0 => return Ok((Self::All, 0)),
            0 => {
                input.charge(rows * 4)?;
                return Ok((Self::Some(vec![NOWHERE; rows]), 0));
            }
            2 => input.blob()?,
            _ => return Err(damaged()),
        };
        if bytes.len() != rows.div_ceil(8) {
            return Err(damaged());
        }
        if bytes
            .iter()
            .zip((0..rows).step_by(8))
            .all(|(&byte, start)| byte.trailing_ones() as usize >= (rows - start).min(8))
        {
            return Ok((Self::All, rows));
        }
        input.charge(rows * 4)?;
        let mut places = vec![NOWHERE; rows];
        let mut next = 0_u32;
        let (whole, tail) = places.as_chunks_mut::<8>();
        for (chunk, &byte) in whole.iter_mut().zip(bytes) {
            *chunk = OFFSETS[usize::from(byte)].map(|n| n.saturating_add(next));
            next += byte.count_ones();
        }
        for (bit, place) in tail.iter_mut().enumerate() {
            if bytes[whole.len()] & (1 << bit) != 0 {
                *place = next;
                next += 1;
            }
        }
        Ok((Self::Some(places), next as usize))
    }
    pub(crate) fn get(&self, row: usize) -> Option<usize> {
        match self {
            Self::All => Some(row),
            Self::Some(places) => (places[row] != NOWHERE).then(|| places[row] as usize),
        }
    }
    fn pick(&self, all: &[u64]) -> Vec<u64> {
        (0..all.len())
            .filter(|&row| self.get(row).is_some())
            .map(|row| all[row])
            .collect()
    }
}

/// Values that [`values`] stored.
#[derive(Debug)]
pub(crate) struct Values {
    /// The kind of all, or of each with its place among those of that kind.
    kinds: Result<u8, Vec<(u8, u32)>>,
    plain: Option<Texts>,
    /// Texts that are numbers.
    near: Option<Vec<u64>>,
    ints: Vec<u64>,
    other: Option<Texts>,
}

/// A value, or text that is a decimal number.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Got<'a> {
    Value(Value<'a>),
    Digits(u64),
}

impl Values {
    fn read(input: &mut Source<'_>, count: usize, times: Option<&[u64]>) -> io::Result<Self> {
        let mut counts = [0_usize; 6];
        let kinds = match input.byte()? {
            u8::MAX => {
                let all = input.blob()?;
                if all.len() != count {
                    return Err(damaged());
                }
                input.charge(count * 8)?;
                // Floats and JSON share a single sequence of texts.
                let mut places = Vec::with_capacity(count);
                if all.iter().copied().max().unwrap_or(0) <= 1 {
                    // Text and integer are common together in the rest.
                    let mut ints = 0_u32;
                    places.extend(all.iter().enumerate().map(|(at, &kind)| {
                        let place = if kind == 0 { at as u32 - ints } else { ints };
                        ints += u32::from(kind);
                        (kind, place)
                    }));
                    counts[1] = ints as usize;
                    counts[0] = count - counts[1];
                } else {
                    for &kind in all {
                        if kind > 5 {
                            return Err(damaged());
                        }
                        let seen = &mut counts[usize::from(kind.min(4))];
                        places.push((kind, *seen as u32));
                        *seen += 1;
                    }
                }
                Err(places)
            }
            kind => {
                *counts.get_mut(usize::from(kind)).ok_or_else(damaged)? = count;
                Ok(kind)
            }
        };
        let (mut plain, mut near) = (None, None);
        if counts[0] > 0 {
            match input.byte()? {
                0 => plain = Some(read_texts(input, counts[0])?),
                1 if counts[0] == count && times.is_some() => {
                    near = Some(read_numbers(input, count, times)?);
                }
                _ => return Err(damaged()),
            }
        }
        let ints = if counts[1] > 0 {
            read_numbers(input, counts[1], None)?
        } else {
            Vec::new()
        };
        let others = counts[4] + counts[5];
        let other = if others > 0 {
            Some(read_texts(input, others)?)
        } else {
            None
        };
        Ok(Self {
            kinds,
            plain,
            near,
            ints,
            other,
        })
    }
    /// Put the values of `other` at the positions `at` among these `count`, so
    /// that equal texts get equal codes. None are stored as numbers.
    fn join(&mut self, count: usize, other: Self, at: &[u32]) -> io::Result<()> {
        if let (Ok(0), Ok(0), Some(all), Some(texts)) =
            (&self.kinds, &other.kinds, &mut self.plain, &other.plain)
        {
            let own = all.codes.take();
            let own = own.unwrap_or_else(|| (0..all.distinct.len() as u32).collect());
            all.codes = Some(interleave(&own, &all.add(texts)?, at));
            return Ok(());
        }
        let length = |texts: &Option<Texts>| texts.as_ref().map_or(0, Texts::len);
        let (plain, others) = (length(&self.plain), length(&self.other));
        let before = [plain, self.ints.len(), 0, 0, others, others];
        let kinds = |values: &Self, count, before: [usize; 6]| -> Vec<(u8, u32)> {
            let places = (0..count).map(|at| values.place(at));
            places
                .map(|(kind, at)| (kind, (at + before[usize::from(kind)]) as u32))
                .collect()
        };
        let own = kinds(self, count, [0; 6]);
        let added = kinds(&other, at.len(), before);
        self.kinds = Err(interleave(&own, &added, at));
        self.ints.extend(other.ints);
        for (all, texts) in [
            (&mut self.plain, other.plain),
            (&mut self.other, other.other),
        ] {
            match (&mut *all, texts) {
                (Some(all), Some(texts)) => {
                    let own = all.codes.take();
                    let own = own.unwrap_or_else(|| (0..all.distinct.len() as u32).collect());
                    all.codes = Some([own, all.add(&texts)?].concat());
                }
                (None, texts) => *all = texts,
                (Some(_), None) => {}
            }
        }
        Ok(())
    }
    /// The kind of a value, and where it is among those of its kind.
    fn place(&self, at: usize) -> (u8, usize) {
        match &self.kinds {
            Ok(kind) => (*kind, at),
            Err(places) => (places[at].0, places[at].1 as usize),
        }
    }
    pub(crate) fn get(&self, at: usize) -> Got<'_> {
        let (kind, at) = self.place(at);
        Got::Value(match kind {
            0 => match (&self.near, &self.plain) {
                (Some(near), _) => return Got::Digits(near[at]),
                (None, Some(plain)) => Value::Text(plain.get(at)),
                (None, None) => unreachable!("was read for its kind"),
            },
            1 => Value::Int(unzigzag(self.ints[at])),
            2 | 3 => Value::Bool(kind == 3),
            _ => {
                let text = self.other.as_ref().expect("was read for its kind").get(at);
                if kind == 4 {
                    Value::Float(text)
                } else {
                    Value::Json(text)
                }
            }
        })
    }
    /// The texts, if all values are texts that are stored as such.
    pub(crate) fn texts(&self) -> Option<&Texts> {
        self.plain
            .as_ref()
            .filter(|_| self.kinds == Ok(0) && self.near.is_none())
    }
    /// Where an integer is, if all are.
    pub(crate) fn integers(&self) -> Option<impl Fn(usize) -> i64 + '_> {
        matches!(self.kinds, Ok(1)).then_some(|at: usize| unzigzag(self.ints[at]))
    }
    /// The stored `ZigZag` numbers themselves distinguish integers.
    pub(crate) fn integer_codes(&self) -> Option<&[u64]> {
        (self.kinds == Ok(1)).then_some(&self.ints)
    }
    /// A small number for a value, which no other value of the column has, or
    /// an integer that has none.
    pub(crate) fn code(&self, at: usize) -> Result<u32, u64> {
        let (kind, at) = self.place(at);
        match kind {
            0 => match &self.plain {
                Some(plain) => Ok(2 + plain.code(at)),
                None => Err(self.near.as_ref().map_or(0, |near| near[at])),
            },
            1 => Err(self.ints[at]),
            2 | 3 => Ok(u32::from(kind == 3)),
            _ => {
                let plain = self.plain.as_ref();
                let plain = plain.map_or(0, |texts| texts.distinct.len() as u32);
                Ok(2 + plain + self.other.as_ref().map_or(0, |other| other.code(at)))
            }
        }
    }
    /// Distinct codes of [`Self::code`].
    pub(crate) fn codes(&self) -> u32 {
        let texts = [&self.plain, &self.other].into_iter().flatten();
        2 + texts.map(|texts| texts.distinct.len() as u32).sum::<u32>()
    }
}
impl Got<'_> {
    fn write(self, out: &mut Vec<u8>) {
        match self {
            Self::Value(value) => value.write(out),
            Self::Digits(number) => {
                out.push(b'"');
                write_number(out, number);
                out.push(b'"');
            }
        }
    }
}

/// Attributes without a column of their own.
#[derive(Debug)]
pub(crate) struct Rest {
    /// Name, and its range among `rows` and `values`.
    pub(crate) names: Vec<(u32, std::ops::Range<usize>)>,
    pub(crate) rows: Vec<u32>,
    pub(crate) values: Values,
}

/// Lines kept as they are.
#[derive(Debug)]
pub(crate) struct Others {
    is_other: Vec<bool>,
    /// A definition of the segment, or one of `texts`.
    known: Vec<Result<u32, u32>>,
    texts: Texts,
}

impl Others {
    /// The lines that are in columns, by their row.
    pub(crate) fn rows(&self) -> impl Iterator<Item = u32> {
        let lines = (0_u32..).zip(&self.is_other);
        lines.filter(|(_, other)| !**other).map(|(line, _)| line)
    }

    /// Those that are no definition of the segment, with the number of records
    /// before each in the block.
    pub(crate) fn unknown(&self) -> impl Iterator<Item = (usize, &[u8])> {
        let others = self.is_other.iter().enumerate();
        let others = others.filter(|(_, other)| **other);
        let others = others.zip(&self.known).enumerate();
        others.filter_map(|(before, ((line, _), known))| {
            let text = known.err()?;
            Some((line - before, self.texts.get(text as usize)))
        })
    }
}

/// Which records have a body, and which of those bodies are in
/// [`Part::SevereBody`].
#[derive(Debug)]
pub(crate) struct Bodies {
    places: Places,
    count: usize,
    severe: Vec<u32>,
}
impl Bodies {
    fn len(&self, part: Part) -> usize {
        match part {
            Part::SevereBody => self.severe.len(),
            _ => self.count - self.severe.len(),
        }
    }
    /// The columns that have the bodies of some of `count` rows, which rise.
    fn used(&self, rows: &[u32], count: usize) -> Vec<Part> {
        let mut used = [self.len(Part::Body) > 0, !self.severe.is_empty()];
        if rows.len() < count {
            let there = std::mem::take(&mut used);
            let mut severe = self.severe.iter().copied().peekable();
            for &row in rows {
                if used == there {
                    break;
                }
                let Some(place) = self.places.get(row as usize) else {
                    continue;
                };
                while severe.next_if(|&at| (at as usize) < place).is_some() {}
                used[usize::from(severe.peek() == Some(&(place as u32)))] = true;
            }
        }
        let parts = [Part::Body, Part::SevereBody].into_iter().zip(used);
        parts
            .filter_map(|(part, used)| used.then_some(part))
            .collect()
    }
    /// The places of the values of one column alone.
    fn places_in(&self, part: Part) -> Places {
        if self.len(part) == self.count {
            return self.places.clone();
        }
        let mut own = vec![NOWHERE; self.count];
        if part == Part::SevereBody {
            for (&at, place) in self.severe.iter().zip(0..) {
                own[at as usize] = place;
            }
        } else {
            let all: Vec<u32> = (0..self.len(part) as u32).collect();
            own = interleave(&all, &vec![NOWHERE; self.severe.len()], &self.severe);
        }
        match &self.places {
            Places::All => Places::Some(own),
            Places::Some(all) => {
                let own = |&place: &u32| own.get(place as usize).copied().unwrap_or(NOWHERE);
                Places::Some(all.iter().map(own).collect())
            }
        }
    }
}

/// Put `some` at the positions `at`, which rise, among `all`.
fn interleave<T: Copy>(all: &[T], some: &[T], at: &[u32]) -> Vec<T> {
    let mut out = Vec::with_capacity(all.len() + some.len());
    let mut rest = all;
    for (&value, &at) in some.iter().zip(at) {
        let (before, after) = rest.split_at(at as usize - out.len());
        out.extend_from_slice(before);
        out.push(value);
        rest = after;
    }
    out.extend_from_slice(rest);
    out
}

/// Something that was read of a block.
#[derive(Debug)]
pub(crate) enum Column {
    Others(Others),
    Numbers(Vec<u64>),
    Optional(Places, Vec<u64>),
    Texts(Places, Texts),
    Values(Places, Values),
    Bodies(Bodies),
    Bits(Vec<bool>),
    Rest(Rest),
}

type Ranges = Vec<(u32, std::ops::Range<usize>)>;

fn rest_ranges(
    input_ref: &mut Source<'_>,
    rows: usize,
    names: usize,
) -> io::Result<(Ranges, usize)> {
    let count = input_ref.number()?;
    let mut ranges = Vec::new();
    let mut total = 0_usize;
    for _ in 0..count {
        let (name, uses) = (input_ref.number()?, input_ref.number()?);
        if name >= names as u64 || uses > rows as u64 {
            return Err(damaged());
        }
        let start = total;
        total += uses as usize;
        ranges.push((name as u32, start..total));
    }
    Ok((ranges, total))
}

/// Rare attributes are stored name by name. With byte gaps, the sum of
/// gaps plus the number of entries is one past the last row. This checks
/// the entire increasing sequence even when the search stops early.
fn selected_rest(
    input: &mut Source<'_>,
    rows: usize,
    selected: &[u32],
    names: usize,
) -> io::Result<Option<Rest>> {
    let (mut ranges, total) = rest_ranges(input, rows, names)?;
    let Some((gaps, [])) = super::pack::small_planes(input, total)? else {
        return Ok(None);
    };
    let mut kept = Vec::new();
    let mut indices = Vec::new();
    for (_, range) in &mut ranges {
        let group = &gaps[range.clone()];
        let sum: u32 = group.iter().map(|&g| u32::from(g)).sum();
        if sum as usize + group.len() > rows {
            return Err(damaged());
        }
        let start = kept.len();
        let mut wanted = selected.iter().copied().peekable();
        let mut next = 0;
        for (at, &gap) in group.iter().enumerate() {
            let row = next + u32::from(gap);
            while wanted.next_if(|&r| r < row).is_some() {}
            if wanted.peek().is_none() {
                break;
            }
            if wanted.next_if_eq(&row).is_some() {
                indices.push(range.start + at);
                kept.push(row);
            }
            next = row + 1;
        }
        *range = start..kept.len();
    }
    // Texts and booleans need only one dictionary. Count the texts up to
    // each selected value instead of building a position for every value.
    let mut text_indices = Vec::new();
    let mut places = Vec::with_capacity(indices.len());
    let count = match input.byte()? {
        0 => {
            for (at, &index) in indices.iter().enumerate() {
                places.push((0, at as u32));
                text_indices.push(index);
            }
            total
        }
        u8::MAX => {
            let kinds = input.blob()?;
            if kinds.len() != total {
                return Err(damaged());
            }
            input.charge(total * 8)?;
            let invalid = kinds
                .iter()
                .fold(0_u8, |bad, &k| bad | u8::from(!matches!(k, 0 | 2 | 3)));
            if invalid != 0 {
                return Ok(None);
            }
            let texts =
                |slice: &[u8]| slice.iter().map(|&k| u32::from(k == 0)).sum::<u32>() as usize;
            let mut count = 0;
            let mut start = 0;
            for index in indices {
                count += texts(&kinds[start..index]);
                start = index;
                let kind = kinds[index];
                places.push((kind, text_indices.len() as u32));
                if kind == 0 {
                    text_indices.push(count);
                }
            }
            count + texts(&kinds[start..])
        }
        _ => return Ok(None),
    };
    if count == 0 || input.byte()? != 0 {
        return Ok(None);
    }
    let Some(plain) = super::text::selected_dictionary(input, count, &text_indices)? else {
        return Ok(None);
    };
    Ok(Some(Rest {
        names: ranges,
        rows: kept,
        values: Values {
            kinds: Err(places),
            plain: Some(plain),
            near: None,
            ints: Vec::new(),
            other: None,
        },
    }))
}

/// Only for readers that never observe unselected records.
pub(super) fn selected(
    id: ColumnId,
    streams: &[Vec<u8>],
    rows: usize,
    selected: &[u32],
    base: Option<&Column>,
    names: usize,
) -> io::Result<Option<Column>> {
    let Some(&last) = selected.last() else {
        return Ok(None);
    };
    let end = last as usize + 1;
    let mut input = Source::new(streams)?;
    let times = match base {
        Some(Column::Numbers(times)) => Some(&times[..]),
        _ => None,
    };
    let column = match id.0 {
        Part::Rest => {
            let Some(rest) = selected_rest(&mut input, rows, selected, names)? else {
                return Ok(None);
            };
            Column::Rest(rest)
        }
        Part::Time | Part::Received => {
            Column::Numbers(super::pack::read_prefix(&mut input, rows, times, end)?)
        }
        Part::Definition | Part::Severity | Part::Attribute => {
            input.charge(rows)?;
            if input.byte()? != 1 {
                return Ok(None);
            }
            if id.0 == Part::Attribute {
                if input.byte()? != 0 {
                    return Ok(None);
                }
                let (plain, near) = match input.byte()? {
                    1 if times.is_some() => (
                        None,
                        Some(super::pack::read_prefix(&mut input, rows, times, end)?),
                    ),
                    0 => {
                        let Some(texts) = super::text::selected_hex(
                            &mut input,
                            rows,
                            selected.iter().map(|&r| r as usize),
                        )?
                        else {
                            return Ok(None);
                        };
                        (Some(texts), None)
                    }
                    _ => return Ok(None),
                };
                let places = if near.is_some() {
                    Places::All
                } else {
                    Places::of(rows, selected, 0)
                };
                Column::Values(
                    places,
                    Values {
                        kinds: Ok(0),
                        plain,
                        near,
                        ints: Vec::new(),
                        other: None,
                    },
                )
            } else {
                Column::Optional(
                    Places::All,
                    super::pack::read_prefix(&mut input, rows, None, end)?,
                )
            }
        }
        Part::Span => {
            let (places, count) = Places::read(&mut input, rows)?;
            let positions = selected.iter().filter_map(|&row| places.get(row as usize));
            let Some(texts) = super::text::selected_hex(&mut input, count, positions)? else {
                return Ok(None);
            };
            let present: Vec<_> = selected
                .iter()
                .copied()
                .filter(|&row| places.get(row as usize).is_some())
                .collect();
            Column::Texts(Places::of(rows, &present, 0), texts)
        }
        _ => return Ok(None),
    };
    input.finish()?;
    Ok(Some(column))
}

/// Only a present string in every row can bypass missing and invalid policies.
pub(super) fn excludes(streams: &[Vec<u8>], rows: usize, wanted: &[&str]) -> io::Result<bool> {
    let mut input = Source::new(streams)?;
    // Only the constant all-present bitmap.
    input.charge(rows)?;
    if input.byte()? != 1
        || input.byte()? != 0
        || input.byte()? != 0
        || !super::text::excludes(&mut input, rows, wanted)?
    {
        return Ok(false);
    }
    input.finish()?;
    Ok(true)
}

/// Read one column of a block with `lines` lines and `rows` records in
/// columns. `base` is the one that [`needs`] tells.
pub(crate) fn decode(
    id: ColumnId,
    streams: &[Vec<u8>],
    lines: usize,
    rows: usize,
    base: Option<&Column>,
    names: usize,
) -> io::Result<Column> {
    let times = match base {
        Some(Column::Numbers(times)) => Some(&times[..]),
        _ => None,
    };
    let mut input = Source::new(streams)?;
    let input_ref = &mut input;
    let column = match id.0 {
        Part::Other => {
            let is_other = read_bits(input_ref, lines)?;
            let others = is_other.iter().filter(|&&other| other).count();
            if others != lines - rows {
                return Err(damaged());
            }
            let known = read_bits(input_ref, others)?;
            let count = known.iter().filter(|&&known| known).count();
            let references = read_numbers(input_ref, count, None)?;
            let mut references = references.into_iter();
            let mut text = 0;
            let known = known
                .into_iter()
                .map(|known| {
                    if known {
                        let number = references.next().ok_or_else(damaged)?;
                        u32::try_from(number).map(Ok).map_err(|_| damaged())
                    } else {
                        text += 1;
                        Ok(Err(text - 1))
                    }
                })
                .collect::<io::Result<Vec<_>>>()?;
            let texts = read_texts(input_ref, others - count)?;
            Column::Others(Others {
                is_other,
                known,
                texts,
            })
        }
        Part::Lengths => Column::Numbers(read_numbers(input_ref, lines, None)?),
        Part::Time | Part::Source => Column::Numbers(read_numbers(input_ref, rows, None)?),
        Part::Received => Column::Numbers(read_numbers(input_ref, rows, times)?),
        Part::Observed
        | Part::Compact
        | Part::Rewritten
        | Part::Severity
        | Part::Dropped
        | Part::Flags
        | Part::Definition => {
            let (places, count) = Places::read(input_ref, rows)?;
            let base = times.map(|times| places.pick(times));
            Column::Optional(places, read_numbers(input_ref, count, base.as_deref())?)
        }
        Part::Redaction
        | Part::SeverityText
        | Part::Trace
        | Part::Span
        | Part::Event
        | Part::ServiceId => {
            let (places, count) = Places::read(input_ref, rows)?;
            Column::Texts(places, read_texts(input_ref, count)?)
        }
        Part::BodyPlace => {
            let (places, count) = Places::read(input_ref, rows)?;
            let severe = read_set_bits(input_ref, count)?;
            Column::Bodies(Bodies {
                places,
                count,
                severe,
            })
        }
        Part::Body | Part::SevereBody => {
            let Some(Column::Bodies(bodies)) = base else {
                return Err(damaged());
            };
            let count = bodies.len(id.0);
            Column::Values(Places::All, Values::read(input_ref, count, None)?)
        }
        Part::Attribute => {
            let (places, count) = Places::read(input_ref, rows)?;
            let base = times.map(|times| places.pick(times));
            Column::Values(places, Values::read(input_ref, count, base.as_deref())?)
        }
        Part::HasSpan => Column::Bits(read_bits(input_ref, rows)?),
        Part::Rest => {
            let (ranges, total) = rest_ranges(input_ref, rows, names)?;
            let gaps = read_numbers(input_ref, total, None)?;
            let mut all = vec![0_u32; total];
            for (_, range) in &ranges {
                let mut next = 0_u64;
                for (slot, &gap) in all[range.clone()].iter_mut().zip(&gaps[range.clone()]) {
                    let row = next.checked_add(gap).filter(|&row| row < rows as u64);
                    let row = row.ok_or_else(damaged)?;
                    *slot = row as u32;
                    next = row + 1;
                }
            }
            Column::Rest(Rest {
                names: ranges,
                rows: all,
                values: Values::read(input_ref, total, None)?,
            })
        }
    };
    input.finish()?;
    Ok(column)
}

/// The earlier column that [`decode`] needs for this one.
pub(crate) fn needs(id: ColumnId, names: &[Name]) -> Option<Part> {
    match id.0 {
        Part::Observed | Part::Received => Some(Part::Time),
        Part::Body | Part::SevereBody => Some(Part::BodyPlace),
        Part::Attribute => names
            .get(id.1 as usize)
            .is_some_and(|name| near_time(name.span, &name.text))
            .then_some(Part::Time),
        _ => None,
    }
}

/// The columns that have the bodies of some of `count` rows, which rise.
pub(crate) fn body_parts(columns: &[(ColumnId, Column)], rows: &[u32], count: usize) -> Vec<Part> {
    match find(columns, (Part::BodyPlace, 0)) {
        Some(Column::Bodies(bodies)) => bodies.used(rows, count),
        _ => Vec::new(),
    }
}

/// Put the bodies that were read into the column [`Part::Body`].
pub(crate) fn join_bodies(columns: &mut Vec<(ColumnId, Column)>) -> io::Result<()> {
    let at = |part| columns.binary_search_by_key(&(part, 0), |(id, _)| *id);
    let Ok(places) = at(Part::BodyPlace) else {
        return Ok(());
    };
    let read = [Part::Body, Part::SevereBody].map(|part| at(part).is_ok());
    let mut take = || match columns.remove(places + 1) {
        (_, Column::Values(_, values)) => Ok(values),
        _ => Err(damaged()),
    };
    let all = [read[0].then(&mut take), read[1].then(&mut take)];
    let Column::Bodies(bodies) = &columns[places].1 else {
        return Err(damaged());
    };
    let body = match all {
        [None, None] => return Ok(()),
        [Some(values), None] => (bodies.places_in(Part::Body), values?),
        [None, Some(values)] => (bodies.places_in(Part::SevereBody), values?),
        [Some(values), Some(severe)] => {
            let mut values = values?;
            values.join(bodies.len(Part::Body), severe?, &bodies.severe)?;
            (bodies.places.clone(), values)
        }
    };
    let body = ((Part::Body, 0), Column::Values(body.0, body.1));
    columns.insert(places + 1, body);
    Ok(())
}

/// One of `columns`, which are in the order of their ids.
pub(crate) fn find(columns: &[(ColumnId, Column)], id: ColumnId) -> Option<&Column> {
    let at = columns.binary_search_by_key(&id, |(id, _)| *id).ok()?;
    Some(&columns[at].1)
}

/// All columns of a block.
pub(crate) struct Lines<'a> {
    /// Index each structural column once for all the records.
    positions: [usize; Part::Attribute as usize],
    columns: Vec<(ColumnId, Column)>,
    names: &'a [Name],
    /// Attributes in the order of a line: name, whether of the span object,
    /// and either a column or a range of the rest.
    order: Vec<(u32, Result<usize, std::ops::Range<usize>>)>,
    /// How much of each range of the rest is for earlier rows.
    used: Vec<usize>,
}

impl<'a> Lines<'a> {
    pub(crate) fn new(columns: Vec<(ColumnId, Column)>, names: &'a [Name]) -> io::Result<Self> {
        let mut order = Vec::new();
        let mut positions = [usize::MAX; Part::Attribute as usize];
        for (at, (id, column)) in columns.iter().enumerate() {
            if id.0 == Part::Attribute {
                order.push((id.1, Ok(at)));
            } else {
                positions[id.0 as usize] = at;
            }
            if let Column::Rest(rest) = column {
                let ranges = rest.names.iter();
                order.extend(ranges.map(|(name, range)| (*name, Err(range.clone()))));
            }
        }
        if order.iter().any(|(name, _)| *name as usize >= names.len()) {
            return Err(damaged());
        }
        // Members of the span object are where that is among the attributes.
        order.sort_by_cached_key(|(name, _)| {
            let name = &names[*name as usize];
            if name.span {
                (SPAN, 1, &*name.text)
            } else {
                (&*name.text, 0, "")
            }
        });
        Ok(Self {
            positions,
            used: vec![0; order.len()],
            columns,
            names,
            order,
        })
    }

    fn column(&self, part: Part) -> Option<&Column> {
        self.columns
            .get(self.positions[part as usize])
            .map(|(_, column)| column)
    }
    fn number(&self, part: Part, row: usize) -> Option<u64> {
        match self.column(part)? {
            Column::Numbers(all) => Some(all[row]),
            Column::Optional(places, all) => places.get(row).map(|at| all[at]),
            _ => None,
        }
    }
    fn text(&self, part: Part, row: usize) -> Option<&[u8]> {
        match self.column(part)? {
            Column::Texts(places, texts) => places.get(row).map(|at| texts.get(at)),
            _ => None,
        }
    }

    /// Write all `lines` as they were, or without those rows that are not to
    /// be kept. Returns the number of each line that was written then.
    pub(crate) fn write(
        &mut self,
        out: &mut Vec<u8>,
        lines: usize,
        definitions: &[Box<str>],
        keep: Option<&[bool]>,
    ) -> io::Result<Vec<u32>> {
        let mut written = Vec::new();
        let lengths = match self.column(Part::Lengths) {
            Some(Column::Numbers(lengths)) if lengths.len() == lines => lengths.clone(),
            _ => return Err(damaged()),
        };
        let others = self
            .columns
            .iter_mut()
            .find(|(id, _)| id.0 == Part::Other)
            .map(|(_, column)| std::mem::replace(column, Column::Bits(Vec::new())));
        let others = match &others {
            Some(Column::Others(others)) => Some(others),
            _ => None,
        };
        let start = out.len();
        let (mut row, mut other) = (0, 0);
        for (line, len) in lengths.into_iter().enumerate() {
            let before = out.len();
            let kept = match others {
                Some(others) if others.is_other[line] => {
                    match others.known[other] {
                        Ok(number) => {
                            let text = definitions.get(number as usize).ok_or_else(damaged)?;
                            out.extend(text.as_bytes());
                            out.push(b'\n');
                        }
                        Err(text) => out.extend(others.texts.get(text as usize)),
                    }
                    true
                }
                _ => false,
            };
            if kept {
                other += 1;
            } else {
                row += 1;
                if keep.is_some_and(|keep| !keep[row - 1]) {
                    continue;
                }
                self.record(out, row - 1)?;
                out.push(b'\n');
            }
            if keep.is_some() {
                written.push(line as u32);
            }
            if (out.len() - before) as u64 != len || out.len() - start > super::MAX_DECODED {
                return Err(damaged());
            }
        }
        Ok(written)
    }

    fn record(&mut self, out: &mut Vec<u8>, row: usize) -> io::Result<()> {
        let number = |out: &mut Vec<u8>, name: &str, value: Option<u64>| {
            if let Some(value) = value {
                member(out, name);
                write_number(out, value);
                out.push(b',');
            }
        };
        let text = |out: &mut Vec<u8>, name: &str, value: Option<&[u8]>| {
            if let Some(value) = value {
                member(out, name);
                out.push(b'"');
                out.extend(value);
                out.extend(b"\",");
            }
        };
        out.push(b'{');
        if let Some(redaction) = self.text(Part::Redaction, row) {
            member(out, "redaction");
            out.extend(redaction);
            out.push(b',');
        }
        let time = self.number(Part::Time, row).ok_or_else(damaged)?;
        match self.number(Part::Source, row).unwrap_or(1) {
            0 => {}
            1 => number(out, "time_unix_nano", Some(time)),
            _ => number(out, "time_unix_nano", Some(0)),
        }
        number(
            out,
            "observed_time_unix_nano",
            self.number(Part::Observed, row),
        );
        let received = self.number(Part::Received, row).ok_or_else(damaged)?;
        if let Some(mask) = self.number(Part::Compact, row) {
            member(out, "vela_c");
            out.push(b'[');
            write_number(out, received);
            out.push(b',');
            write_number(out, mask);
            if let Some(rewritten) = self.number(Part::Rewritten, row) {
                out.push(b',');
                write_number(out, rewritten);
            }
            out.extend(b"],");
        } else {
            number(out, "received_unix_nano", Some(received));
        }
        number(out, "severity_number", self.number(Part::Severity, row));
        text(out, "severity_text", self.text(Part::SeverityText, row));
        if let Some(Column::Values(places, values)) = self.column(Part::Body)
            && let Some(at) = places.get(row)
        {
            member(out, "body");
            values.get(at).write(out);
            out.push(b',');
        }
        self.attributes(out, row);
        number(
            out,
            "dropped_attributes_count",
            self.number(Part::Dropped, row),
        );
        text(out, "trace_id", self.text(Part::Trace, row));
        text(out, "span_id", self.text(Part::Span, row));
        number(out, "flags", self.number(Part::Flags, row));
        text(out, "event_name", self.text(Part::Event, row));
        number(out, "res", self.number(Part::Definition, row));
        text(out, "vela_service_id", self.text(Part::ServiceId, row));
        close(out);
        Ok(())
    }

    fn attributes(&mut self, out: &mut Vec<u8>, row: usize) {
        let has_span = match self.column(Part::HasSpan) {
            Some(Column::Bits(bits)) => bits[row],
            _ => false,
        };
        let start = out.len();
        member(out, "attributes");
        out.push(b'{');
        let empty = out.len();
        let mut used = std::mem::take(&mut self.used);
        let mut span_open = false;
        let mut span_done = !has_span;
        for ((name, place), used) in self.order.iter().zip(&mut used) {
            let name = &self.names[*name as usize];
            let value = match place {
                Ok(column) => match &self.columns[*column].1 {
                    Column::Values(places, values) => places.get(row).map(|at| values.get(at)),
                    _ => None,
                },
                Err(range) => match self.column(Part::Rest) {
                    Some(Column::Rest(rest)) => {
                        // Rows can be left out.
                        let rows = &rest.rows[range.clone()];
                        *used += rows[*used..]
                            .iter()
                            .take_while(|&&r| (r as usize) < row)
                            .count();
                        (rows.get(*used) == Some(&(row as u32)))
                            .then(|| rest.values.get(range.start + *used))
                    }
                    _ => None,
                },
            };
            if !span_done && !span_open && (name.span || &*name.text > SPAN) {
                string(out, SPAN);
                out.push(b'{');
                span_open = true;
            }
            if span_open && !name.span {
                close(out);
                out.push(b',');
                (span_open, span_done) = (false, true);
            }
            if let Some(value) = value {
                string(out, &name.text);
                value.write(out);
                out.push(b',');
            }
        }
        self.used = used;
        if !span_done && !span_open {
            string(out, SPAN);
            out.push(b'{');
            span_open = true;
        }
        if span_open {
            close(out);
            out.push(b',');
        }
        if out.len() == empty {
            out.truncate(start);
        } else {
            close(out);
            out.push(b',');
        }
    }
}

fn string(out: &mut Vec<u8>, name: &str) {
    out.push(b'"');
    out.extend(name.as_bytes());
    out.extend(b"\":");
}
fn member(out: &mut Vec<u8>, name: &str) {
    string(out, name);
}
/// End an object whose members end with a comma.
fn close(out: &mut Vec<u8>) {
    match out.last_mut() {
        Some(last @ b',') => *last = b'}',
        _ => out.push(b'}'),
    }
}

/// Put the lines of a block together again.
#[cfg(test)]
pub(crate) fn round_trip(text: &[u8]) -> (Vec<Encoded>, usize) {
    let mut names = Names::default();
    let mut definitions: Vec<Box<str>> = Vec::new();
    let lines = text.split_inclusive(|&b| b == b'\n').count();
    let encoded = encode(text, lines, &mut names, &mut |line| {
        let line = std::str::from_utf8(line).unwrap();
        line.contains("\"vela_def\":\"res\"").then(|| {
            definitions.push(line.into());
            definitions.len() as u32 - 1
        })
    });
    let mut others = 0;
    let mut columns: Vec<(ColumnId, Column)> = Vec::new();
    if encoded[0].id.0 == Part::Other {
        // The container has this number.
        let mut input = Source::new(&encoded[0].streams).unwrap();
        others = read_bits(&mut input, lines)
            .unwrap()
            .iter()
            .filter(|&&b| b)
            .count();
    }
    for column in &encoded {
        let base = needs(column.id, &names.all);
        let base = base.and_then(|part| find(&columns, (part, 0)));
        let got = decode(
            column.id,
            &column.streams,
            lines,
            lines - others,
            base,
            names.all.len(),
        )
        .unwrap_or_else(|_| panic!("{:?}", column.id));
        columns.push((column.id, got));
    }
    join_bodies(&mut columns).unwrap();
    let mut out = Vec::new();
    let mut whole = Lines::new(columns, &names.all).unwrap();
    whole.write(&mut out, lines, &definitions, None).unwrap();
    if out != text {
        let pairs = out.split(|&b| b == b'\n').zip(text.split(|&b| b == b'\n'));
        for (out, text) in pairs {
            assert_eq!(String::from_utf8_lossy(out), String::from_utf8_lossy(text));
        }
        panic!("lines are missing");
    }
    (encoded, others)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_attributes_check_even_the_unselected_gaps_and_codes() {
        // Two names, each present in every other row. The last gap
        // and code are both outside the selection.
        let mut out = Sink::default();
        out.number(2);
        for name in 0..2 {
            out.number(name);
            out.number(512);
        }
        out.main.extend([4, 0, 1]); // One byte plane of gaps.
        out.blob(vec![1; 1024]);
        out.byte(u8::MAX);
        let kinds: Vec<_> = (0..1024)
            .map(|i| match i % 17 {
                1 => 2,
                4 => 3,
                _ => 0,
            })
            .collect();
        let count = memchr::memchr_iter(0, &kinds).count();
        out.blob(kinds);
        out.main.extend([0, 1]); // Text dictionary.
        let dictionary: Vec<_> = (0..300).map(|i| format!("value-{i}")).collect();
        out.number(dictionary.len() as u64);
        texts(
            &mut out,
            &dictionary.iter().map(String::as_bytes).collect::<Vec<_>>(),
        );
        out.main.extend([4, 0, 9]); // Two byte planes of codes.
        let codes = (0..count).map(|i| (i * 97 % 300) as u16);
        out.blob(codes.clone().map(|code| code as u8).collect());
        out.blob(codes.map(|code| (code >> 8) as u8).collect());
        let streams = out.into_streams();
        let id = (Part::Rest, 0);
        let rows = [0, 1, 3, 9, 16, 17, 97, 513];
        let full = |data: &[Vec<u8>]| decode(id, data, 1024, 1024, None, 2);
        let sparse = |data: &[Vec<u8>]| selected(id, data, 1024, &rows, None, 2);
        let Column::Rest(all) = full(&streams).unwrap() else {
            panic!()
        };
        let Some(Column::Rest(some)) = sparse(&streams).unwrap() else {
            panic!()
        };
        for ((_, range), (_, kept)) in all.names.iter().zip(&some.names) {
            let expected: Vec<_> = range
                .clone()
                .filter(|&i| rows.contains(&all.rows[i]))
                .map(|i| (all.rows[i], all.values.get(i)))
                .collect();
            let got: Vec<_> = kept
                .clone()
                .map(|i| (some.rows[i], some.values.get(i)))
                .collect();
            assert_eq!(got, expected);
        }
        for stream in [1, streams.len() - 1] {
            let mut bad = streams.clone();
            *bad[stream].last_mut().unwrap() = 255;
            assert!(full(&bad).is_err());
            assert!(sparse(&bad).is_err());
        }
    }

    #[test]
    fn any_lines_come_back_as_they_were() {
        let lines = [
            r#"{"vela_def":"epoch","epoch":"4ebfb012e771a8a78f32ad571ca25859","start_ordinal":0}"#,
            r#"{"vela_def":"res","id":1,"resource":{"attributes":{"service.name":"a"}}}"#,
            r#"{"time_unix_nano":5,"vela_c":[9,2],"res":1}"#,
            r#"{"time_unix_nano":0,"observed_time_unix_nano":7,"received_unix_nano":9}"#,
            r#"{"observed_time_unix_nano":0,"received_unix_nano":9,"body":null}"#,
            r#"{"received_unix_nano":18446744073709551615,"body":"a\"b\\","attributes":{"a":1,"b":-0,"c":-5,"d":1.50,"e":1e9,"f":[1,{"x":"]}"}],"g":{},"h":"","i":"é\u00e9","j":true,"k":false,"l":null,"m":9223372036854775808}}"#,
            r#"{"received_unix_nano":3,"attributes":{"a":"x","otel.span":{},"z":"y"}}"#,
            r#"{"received_unix_nano":3,"attributes":{"otel.span":{"end_unix_nano":"12","start_unix_nano":"012"}}}"#,
            r#"{"received_unix_nano":3,"attributes":{"otel.span":{"end_unix_nano":"4"},"zz":1},"trace_id":"AB","span_id":"0a"}"#,
            r#"{"received_unix_nano":3,"attributes":{"otel.span":"text"}}"#,
            r#"{"received_unix_nano":3,"attributes":{"b":1,"a":2}}"#,
            r#"{"received_unix_nano":3,"attributes":{}}"#,
            r#"{"received_unix_nano":03}"#,
            r#"{ "received_unix_nano":3}"#,
            r#"{"received_unix_nano":3,"new_member":1}"#,
            r#"{"ts_ms":5,"level":"info","service":"a","msg":"legacy"}"#,
            "",
            "  ",
            "not json at all",
            r#"{"redaction":{"policy_version":1},"time_unix_nano":5,"vela_c":[9,770,1],"severity_number":9,"severity_text":"odd","body":"x 12","attributes":{"otel.span":{"a":1},"p":"q"},"dropped_attributes_count":3,"trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","flags":1,"event_name":"e","res":1,"vela_service_id":"s"}"#,
        ];
        for text in lines {
            round_trip(format!("{text}\n").as_bytes());
        }
        let all = lines.join("\n") + "\n";
        let (_, others) = round_trip(all.as_bytes());
        // Two definitions, and lines that a writer would not make.
        assert_eq!(others, 12);
        // A last line without an end, which a seal never has.
        round_trip(all.trim_end().as_bytes());
        let many: String = (0..300)
            .map(|n| lines[n * 7 % lines.len()].replace('3', &n.to_string()) + "\n")
            .collect();
        round_trip(many.as_bytes());
    }

    const BODIES: [Option<&str>; 8] = [
        None,
        Some("null"),
        Some("\"same\""),
        Some("\"\""),
        Some("7"),
        Some("true"),
        Some("1.5"),
        Some("{\"a\":[\"same\"]}"),
    ];

    fn line(severity: Option<u64>, body: Option<&str>) -> String {
        let severity = severity.map(|number| format!(",\"severity_number\":{number}"));
        let body = body.map(|body| format!(",\"body\":{body}"));
        let (severity, body) = (severity.unwrap_or_default(), body.unwrap_or_default());
        format!("{{\"received_unix_nano\":3{severity}{body}}}\n")
    }

    fn read_all(encoded: &[Encoded], rows: usize) -> Vec<(ColumnId, Column)> {
        let mut columns = Vec::new();
        for column in encoded {
            let base = needs(column.id, &[]);
            let base = base.and_then(|part| find(&columns, (part, 0)));
            let got = decode(column.id, &column.streams, rows, rows, base, 0).unwrap();
            columns.push((column.id, got));
        }
        columns
    }

    #[test]
    fn the_severity_number_alone_decides_where_a_body_is() {
        let parts = |text: &str| -> Vec<Part> {
            let (encoded, others) = round_trip(text.as_bytes());
            assert_eq!(others, 0);
            let parts = encoded.iter().map(|column| column.id.0);
            parts
                .filter(|part| *part == Part::BodyPlace || part.is_body())
                .collect()
        };
        for number in [None, Some(0), Some(9), Some(16), Some(17), Some(24)] {
            let severe = number >= Some(17);
            let part = [Part::Body, Part::SevereBody][usize::from(severe)];
            for body in &BODIES[1..] {
                let text = line(number, *body);
                assert_eq!(parts(&text), [Part::BodyPlace, part], "{text}");
                let text = line(number, None) + &text;
                assert_eq!(parts(&text), [Part::BodyPlace, part], "{text}");
            }
            assert_eq!(parts(&line(number, None)), []);
        }
        let both = line(Some(17), Some("1")) + &line(Some(16), Some("1"));
        let all = [Part::BodyPlace, Part::Body, Part::SevereBody];
        assert_eq!(parts(&both), all);
    }

    #[test]
    fn joined_bodies_have_one_code_for_each_value() {
        let of_kind: Vec<&[Option<&str>]> = (1..BODIES.len()).map(|at| &BODIES[at..=at]).collect();
        let sets = [&BODIES[..], &BODIES[1..], &BODIES[2..4]];
        // Texts that are all different have no dictionary.
        let different: Vec<String> = (0..20).map(|n| format!("\"{n}{n}x\"")).collect();
        let different: Vec<Option<&str>> = different.iter().map(|text| Some(&**text)).collect();
        let mixed: Vec<_> = different.iter().copied().chain([Some("true")]).collect();
        let sets = [&sets[..], &[&different, &different[7..], &mixed]].concat();
        for plain in sets.iter().chain(&of_kind) {
            for severe in sets.iter().chain(&of_kind) {
                let rows: Vec<(bool, Option<&str>)> = (0..90)
                    .map(|row| {
                        let is_severe = row % 3 == 1;
                        let of = if is_severe { severe } else { plain };
                        (is_severe, of[row / 3 % of.len()])
                    })
                    .collect();
                let text: String = rows
                    .iter()
                    .map(|&(severe, body)| line(severe.then_some(21), body))
                    .collect();
                let (encoded, _) = round_trip(text.as_bytes());
                let mut columns = read_all(&encoded, rows.len());
                join_bodies(&mut columns).unwrap();
                assert!(find(&columns, (Part::SevereBody, 0)).is_none());
                let Some(Column::Values(places, values)) = find(&columns, (Part::Body, 0)) else {
                    assert!(rows.iter().all(|row| row.1.is_none()));
                    continue;
                };
                let mut codes: Map<&str, Result<u32, u64>> = Map::default();
                for (row, (_, body)) in rows.iter().enumerate() {
                    let at = places.get(row);
                    assert_eq!(at.is_some(), body.is_some());
                    let (Some(at), Some(body)) = (at, body) else {
                        continue;
                    };
                    let mut out = Vec::new();
                    values.get(at).write(&mut out);
                    assert_eq!(out, body.as_bytes());
                    let code = values.code(at);
                    assert!(code.is_err() || code.unwrap() < values.codes());
                    assert_eq!(*codes.entry(body).or_insert(code), code, "{body}");
                }
                let mut distinct: Vec<_> = codes.values().collect();
                distinct.sort_unstable();
                distinct.dedup();
                assert_eq!(distinct.len(), codes.len());
            }
        }
    }
}

#[cfg(test)]
mod sizes {
    /// Sizes of the columns of sample files: `VELA_COL_SAMPLES=a:b cargo test
    /// --release col::shred::sizes -- --ignored --nocapture`.
    #[test]
    #[ignore = "needs sample files"]
    fn of_samples() {
        for path in std::env::var("VELA_COL_SAMPLES").unwrap().split(':') {
            let text = std::fs::read(path).unwrap();
            let mut sizes = std::collections::BTreeMap::new();
            let (mut start, mut lines, mut total) = (0, 0, 0);
            let began = std::time::Instant::now();
            while start < text.len() {
                let (mut end, mut rows) = (start, 0);
                while end < text.len()
                    && rows < crate::col::MAX_ROWS
                    && end - start < crate::col::TARGET_RAW_BYTES
                {
                    end += memchr::memchr(b'\n', &text[end..]).unwrap() + 1;
                    rows += 1;
                }
                let (columns, _) = super::round_trip(&text[start..end]);
                for column in columns {
                    let size: usize = column
                        .streams
                        .iter()
                        .map(|s| zstd::bulk::compress(s, 3).unwrap().len().min(s.len()) + 10)
                        .sum();
                    total += size;
                    *sizes.entry((column.id, column.streams.len())).or_insert(0) += size;
                }
                start = end;
                lines += rows;
            }
            println!(
                "{path}: {lines} lines, {:.2} bytes each, {:?}",
                total as f64 / lines as f64,
                began.elapsed()
            );
            let mut sizes: Vec<_> = sizes.into_iter().collect();
            sizes.sort_by_key(|s| std::cmp::Reverse(s.1));
            for (id, size) in sizes.iter().take(12) {
                println!("  {id:?} {:.2}", *size as f64 / lines as f64);
            }
        }
    }
}
