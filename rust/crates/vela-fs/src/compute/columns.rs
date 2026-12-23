//! Plans on the columns of a block, without putting its lines together.
//!
//! The result is that of decoding the lines. What is rare enough not to be
//! worth a second implementation is refused, and those lines are decoded:
//! records in an older form, ids that change their definition, attributes that
//! stand for something else, and filter expressions.

use crate::blocks::Blocks;
use crate::col::damaged;
use crate::col::file::{Footer, Reader};
use crate::col::shred::{self, Column, ColumnId, Got, Part, Places, SPAN, Value, Values};
use crate::col::text::Texts;
use crate::keys::Current;
use crate::prefilter::IgnoreCase;
use crate::raw::fold::{Map, State};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use vela_compute::{Code, Instruction, Pacer, PhysicalPlan, RowSlots, Scalar as S, Type};
use vela_core::{Line, QuerySpec, Severity, classify, compact, severity_from_number};

/// What reading any column takes, besides its bytes and its rows.
const COLUMN: usize = 768;
/// Combinations of two values up to this are numbered without hashing.
const SMALL_TABLE: usize = 1 << 14;

/// Where a field of a plan, or a member of a condition, comes from.
#[derive(Debug, Clone, PartialEq)]
enum Origin {
    Service,
    Level,
    Time,
    Message,
    Event,
    Trace,
    Span,
    /// A member of the definition.
    Defined(String),
    /// An attribute by the number of its name. `None` is in no record.
    Attribute(Option<u32>),
}

impl Origin {
    /// Of a member of the fields of a record.
    fn field(footer: &Footer, name: &str) -> Option<Self> {
        Some(match name {
            // An object, and attributes that a record shows elsewhere.
            SPAN | "legacy.code" | "legacy.id" => return None,
            _ => {
                let attribute = footer.attribute(name);
                let other = match name {
                    "span_id" => Self::Span,
                    "event_name" => Self::Event,
                    _ if name.starts_with("resource.") || name.starts_with("scope.") => {
                        Self::Defined(name.to_owned())
                    }
                    _ => return Some(Self::Attribute(attribute)),
                };
                // Which of the two a record shows is up to the record.
                if attribute.is_some() {
                    return None;
                }
                other
            }
        })
    }
}

/// A list of constant alternatives for the sole string field. Inspect
/// the lowered comparisons so no other expression can qualify.
fn alternatives(plan: &PhysicalPlan) -> Option<Vec<&str>> {
    use Instruction::{Apply, Const, Load};
    if plan.track.is_some()
        || plan.logical.plan.fields.len() != 1
        || plan.logical.plan.fields.values().next()?.ty != Type::String
    {
        return None;
    }
    let code = &plan.predicate.as_ref()?.code;
    let mut pending = vec![code.last()?];
    let mut wanted = Vec::new();
    while let Some(op) = pending.pop() {
        match *op {
            Apply(Code::Or, a, b) => {
                pending.push(code.get(usize::from(a))?);
                pending.push(code.get(usize::from(b))?);
            }
            Apply(Code::Eq, a, b) => {
                let (Load(0), Const(S::String(value))) =
                    (code.get(usize::from(a))?, code.get(usize::from(b))?)
                else {
                    return None;
                };
                wanted.push(value.as_ref());
            }
            _ => return None,
        }
    }
    Some(wanted)
}

/// What a plan and a query need of one segment.
pub(super) struct Columnar<'a> {
    blocks: &'a Blocks,
    current: &'a Current,
    footer: &'a Footer,
    plan: &'a PhysicalPlan,
    spec: &'a QuerySpec,
    origins: Vec<Origin>,
    equal: Vec<(Origin, &'a str)>,
    contains: Option<IgnoreCase>,
    decisive: Option<Decisive>,
    alternatives: Option<Vec<&'a str>>,
    /// The definition of each id.
    definitions: &'a Definitions,
    /// Opened with the first block that is read.
    reader: Option<Reader>,
}

/// The only field of a plan that can be missing or invalid, if the predicate
/// tests its value alone. A record that fails a test changes nothing.
struct Decisive {
    slot: usize,
    ty: Type,
    /// The plan has no other use for it, so records that pass are alike.
    only: bool,
}

pub(crate) type Definitions = Map<u64, Definition>;

/// What the records with one definition have because of it.
#[derive(Debug)]
pub(crate) struct Definition {
    number: u32,
    service: String,
    fields: BTreeMap<String, serde_json::Value>,
}
impl Definition {
    fn parse(number: u32, line: &str) -> Option<Self> {
        let Some(Line::Definition(_, definition)) = classify(line) else {
            return None;
        };
        let fields = definition.row_fields();
        Some(Self {
            number,
            service: definition.row_service().to_owned(),
            fields: fields.map(|(name, value)| (name, value.clone())).collect(),
        })
    }
}
/// The service of records without a definition.
const NO_SERVICE: &str = "unknown";

/// A column by rows: the place of each value, and the values.
pub struct Cells<'c> {
    places: Cow<'c, Places>,
    data: Data<'c>,
}
#[derive(Clone, Copy)]
enum Data<'c> {
    Texts(&'c Texts),
    Values(&'c Values),
}

fn text(bytes: &[u8]) -> io::Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| damaged())
}
fn parse(bytes: &[u8]) -> io::Result<serde_json::Value> {
    serde_json::from_slice(bytes).map_err(|_| damaged())
}

/// A value as decoding its line gives it.
pub enum Decoded<'a> {
    Text(Cow<'a, str>),
    Int(i64),
    Other(serde_json::Value),
}
impl<'a> Decoded<'a> {
    fn of(value: Got<'a>) -> io::Result<Self> {
        Ok(match value {
            Got::Digits(number) => Self::Text(number.to_string().into()),
            Got::Value(Value::Text(bytes)) => Self::Text(text(bytes)?.into()),
            Got::Value(Value::Int(number)) => Self::Int(number),
            Got::Value(Value::Bool(bool)) => Self::Other(bool.into()),
            Got::Value(Value::Float(bytes) | Value::Json(bytes)) => match parse(bytes)? {
                serde_json::Value::String(text) => Self::Text(text.into()),
                other => Self::Other(other),
            },
        })
    }
    fn scalar(&self) -> S {
        match self {
            Self::Text(text) => S::text(text),
            Self::Int(number) => S::Int(*number),
            Self::Other(value) => S::from_json(value),
        }
    }
    #[must_use]
    pub fn json(self) -> serde_json::Value {
        match self {
            Self::Text(text) => text.into_owned().into(),
            Self::Int(number) => number.into(),
            Self::Other(value) => value,
        }
    }
    /// The message of a record with this body.
    fn message(self) -> Cow<'a, str> {
        match self {
            Self::Text(text) => text,
            Self::Int(number) => number.to_string().into(),
            Self::Other(serde_json::Value::Null) => "".into(),
            Self::Other(value) => value.to_string().into(),
        }
    }
}

impl<'c> Data<'c> {
    fn get(self, at: usize) -> io::Result<Decoded<'c>> {
        match self {
            Self::Texts(texts) => Ok(Decoded::Text(text(texts.get(at))?.into())),
            Self::Values(values) => Decoded::of(values.get(at)),
        }
    }
}

impl Cells<'_> {
    pub fn get(&self, row: usize) -> io::Result<Option<Decoded<'_>>> {
        self.places.get(row).map(|at| self.data.get(at)).transpose()
    }

    /// Equal numbers for equal values of these rows, and 0 for none. Rows can
    /// have another number in spite of an equal value.
    #[must_use]
    pub fn codes(&self, rows: &[u32]) -> Vec<u32> {
        let places = rows.iter().map(|&row| self.places.get(row as usize));
        match self.data {
            Data::Texts(texts) => match (&*self.places, &texts.codes) {
                (Places::All, Some(codes)) => {
                    rows.iter().map(|&row| codes[row as usize] + 1).collect()
                }
                _ => places
                    .map(|at| at.map_or(0, |at| texts.code(at) + 1))
                    .collect(),
            },
            Data::Values(values) => {
                if let Some(ints) = values.integer_codes()
                    && let Some(&least) = ints.iter().min()
                    && ints.iter().max().unwrap() - least < SMALL_TABLE as u64 - 1
                {
                    return places
                        .map(|at| at.map_or(0, |i| (ints[i] - least) as u32 + 1))
                        .collect();
                }
                let mut known: Map<u64, u32> = Map::default();
                let mut code = |at| match values.code(at) {
                    Ok(code) => code + 1,
                    // Numbers, which have no dictionary.
                    Err(number) => {
                        let next = values.codes() + known.len() as u32 + 1;
                        *known.entry(number).or_insert(next)
                    }
                };
                places.map(|at| at.map_or(0, &mut code)).collect()
            }
        }
    }

    /// Group a complete column in one pass. For many distinct values it
    /// pays to filter first. Missing values have a group of their own.
    fn histogram(&self, rows: usize, selective: bool) -> Option<Vec<(u32, u64)>> {
        // Bound the work before allocating a table or walking the codes.
        let limit = if selective { rows / 32 } else { rows };
        let all = 0..rows as u32;
        match self.data {
            Data::Texts(texts) if texts.distinct.len() <= limit.min(rows / 8) => {
                let codes = texts.codes.as_ref()?;
                let size = texts.distinct.len();
                Some(match &*self.places {
                    Places::All => Groups::histogram(size, codes.iter().copied().zip(all)),
                    places @ Places::Some(_) => Groups::histogram(
                        size + 1,
                        all.map(|row| {
                            (
                                places.get(row as usize).map_or(size as u32, |i| codes[i]),
                                row,
                            )
                        }),
                    ),
                })
            }
            Data::Values(values) => {
                let ints = values.integer_codes()?;
                let least = *ints.iter().min()?;
                let width = *ints.iter().max()? - least;
                // A wide range can still be just two different numbers.
                if width >= rows as u64 {
                    return None;
                }
                Groups::bounded(
                    width as usize + 2,
                    limit,
                    all.map(|row| {
                        let code = self
                            .places
                            .get(row as usize)
                            .map_or(0, |i| (ints[i] - least) as u32 + 1);
                        (code, row)
                    }),
                )
            }
            Data::Texts(_) => None,
        }
    }

    /// Drop those rows whose value fails `test`, which runs once for each
    /// distinct text.
    pub fn retain(
        &self,
        rows: &mut Vec<u32>,
        missing: bool,
        mut test: impl FnMut(Decoded<'_>) -> bool,
    ) -> io::Result<()> {
        let mut known: Vec<Option<bool>> = Vec::new();
        let mut result = Ok(());
        let mut check = |at: usize| match self.data.get(at) {
            Ok(value) => test(value),
            Err(err) => {
                result = Err(err);
                false
            }
        };
        if let Data::Texts(texts) = self.data {
            known.resize(texts.distinct.len(), None);
            let mut check = |at, code: u32| *known[code as usize].get_or_insert_with(|| check(at));
            if let (Places::All, Some(codes)) = (&*self.places, &texts.codes) {
                rows.retain(|&row| check(row as usize, codes[row as usize]));
            } else {
                rows.retain(|&row| {
                    let at = self.places.get(row as usize);
                    at.map_or(missing, |at| check(at, texts.code(at)))
                });
            }
            return result;
        }
        let Data::Values(values) = self.data else {
            unreachable!()
        };
        rows.retain(|&row| {
            let Some(at) = self.places.get(row as usize) else {
                return missing;
            };
            // A number is as fast to test as to look up.
            let Ok(code) = values.code(at) else {
                return check(at);
            };
            let code = code as usize;
            if known.len() <= code {
                known.resize(code + 1, None);
            }
            *known[code].get_or_insert_with(|| check(at))
        });
        result
    }
}

/// The columns of one block that were read. [`Part::Body`] has all bodies that
/// are needed, wherever they were.
struct Block {
    columns: Vec<(ColumnId, Column)>,
    rows: usize,
    first_ms: u64,
}

pub(crate) mod keys;
pub(crate) mod rows;
pub(crate) mod select;

fn definitions(footer: &Footer) -> Option<&Definitions> {
    if footer.defined.len() > vela_core::MAX_FILE_DEFS {
        return None;
    }
    let parse = || {
        let defined = footer.defined.iter().map(|&(_, id, number)| {
            let line = &footer.definitions[number as usize];
            Some((u64::from(id), Definition::parse(number, line)?))
        });
        defined.collect()
    };
    footer.parsed.get_or_init(parse).as_ref()
}

fn searchable(footer: &Footer) -> bool {
    !footer.names.iter().any(|name| {
        let text = &*name.text;
        !name.span
            && (matches!(text, "legacy.code" | "legacy.id" | "event_name")
                || text.starts_with("resource.")
                || text.starts_with("scope."))
    })
}
/// Keep the rows with the needle in their message, event name or a text
/// among their fields.
fn search(
    footer: &Footer,
    definitions: &Definitions,
    block: &Block,
    needle: &IgnoreCase,
    rows: &mut Vec<u32>,
) -> io::Result<()> {
    let mut found = vec![false; block.rows];
    // The id of a record hides an attribute of that name.
    let ids = block.cells((Part::Span, 0));
    let mut search = |cells: Option<Cells<'_>>, id: ColumnId| {
        let name = footer.names.get(id.1 as usize);
        let hidden = id.0 == Part::Attribute && name.is_some_and(|n| &*n.text == "span_id");
        let cells = cells.ok_or_else(damaged)?;
        match cells.data {
            Data::Texts(texts) if !hidden && texts.distinct.ascii().is_some() => {
                let hits = texts.distinct.matches(needle);
                if hits.contains(&true) {
                    for &row in &*rows {
                        let row = row as usize;
                        if let Some(at) = cells.places.get(row) {
                            found[row] |= hits[texts.code(at) as usize];
                        }
                    }
                }
                return Ok(());
            }
            Data::Values(values) if id.0 != Part::Body && values.integer_codes().is_some() => {
                return Ok(());
            }
            _ => (),
        }
        let mut hit = rows.clone();
        hit.retain(|&row| {
            let has_id = |ids: &Cells<'_>| ids.places.get(row as usize).is_some();
            let is_hidden = hidden && ids.as_ref().is_some_and(has_id);
            !found[row as usize] && !is_hidden
        });
        cells.retain(&mut hit, false, |value| match value {
            Decoded::Int(_) | Decoded::Other(_) if id.0 != Part::Body => false,
            value => needle.is_in(value.message().as_bytes()),
        })?;
        for row in hit {
            found[row as usize] = true;
        }
        io::Result::Ok(())
    };
    for &(id, _) in &block.columns {
        if matches!(
            id.0,
            Part::Body | Part::Event | Part::Span | Part::Attribute
        ) {
            search(block.cells(id), id)?;
        }
    }
    if let Some(Column::Rest(rest)) = block.column((Part::Rest, 0)) {
        for &(name, _) in &rest.names {
            if !footer.names[name as usize].span {
                search(block.attribute(name), (Part::Attribute, name))?;
            }
        }
    }
    let implied = needle.is_in(SPAN.as_bytes());
    let defined: Map<u64, bool> = definitions
        .iter()
        .map(|(&id, definition)| {
            let texts = definition.fields.values();
            let mut texts = texts.filter_map(serde_json::Value::as_str);
            (id, texts.any(|text| needle.is_in(text.as_bytes())))
        })
        .collect();
    let is_implied = block.implied_events();
    let ids = block.numbers(Part::Definition);
    rows.retain(|&row| {
        let row = row as usize;
        found[row] || implied && is_implied(row) || ids(row).is_some_and(|id| defined[&id])
    });
    Ok(())
}

/// A contiguous set of definition numbers needs only a range check.
fn known_ids(ids: &[u64], definitions: &Definitions) -> bool {
    if definitions.len() <= ids.len() / 8
        && let Some(&first) = definitions.keys().min()
        && definitions.keys().max().unwrap() - first == definitions.len() as u64 - 1
    {
        return ids
            .iter()
            .map(|id| id.wrapping_sub(first))
            .max()
            .is_none_or(|last| last < definitions.len() as u64);
    }
    ids.chunk_by(|a, b| a == b)
        .all(|run| definitions.contains_key(&run[0]))
}

impl Block {
    fn valid(&self, definitions: &Definitions) -> bool {
        for part in [Part::Severity, Part::Definition, Part::Compact] {
            let most = if part == Part::Severity {
                u64::from(u8::MAX)
            } else {
                u64::from(u32::MAX)
            };
            // The bounds are masks of the low 8 or 32 bits. A bit outside
            // the mask in any value survives the union.
            if let Some(Column::Optional(_, all)) = self.column((part, 0))
                && all.iter().fold(0, |bits, n| bits | n) > most
            {
                return false;
            }
        }
        if let Some(Column::Optional(_, ids)) = self.column((Part::Definition, 0))
            && !known_ids(ids, definitions)
        {
            return false;
        }
        if let Some(Column::Texts(_, texts)) = self.column((Part::SeverityText, 0)) {
            let all = &texts.distinct;
            return all.ascii().is_some()
                || (0..all.len()).all(|i| std::str::from_utf8(all.get(i)).is_ok());
        }
        true
    }

    fn column(&self, id: ColumnId) -> Option<&Column> {
        shred::find(&self.columns, id)
    }
    fn cells(&self, id: ColumnId) -> Option<Cells<'_>> {
        let (places, data) = match self.column(id)? {
            Column::Texts(places, texts) => (places, Data::Texts(texts)),
            Column::Values(places, values) => (
                places,
                // The common column of texts is told apart once, not for each row.
                values.texts().map_or(Data::Values(values), Data::Texts),
            ),
            _ => return None,
        };
        Some(Cells {
            places: Cow::Borrowed(places),
            data,
        })
    }
    fn number(&self, part: Part, row: usize) -> Option<u64> {
        self.numbers(part)(row)
    }
    /// [`Self::number`] for many rows.
    fn numbers(&self, part: Part) -> impl Fn(usize) -> Option<u64> + '_ {
        let column = self.column((part, 0));
        move |row| match column? {
            Column::Numbers(all) => Some(all[row]),
            Column::Optional(places, all) => places.get(row).map(|at| all[at]),
            _ => None,
        }
    }
    fn attribute(&self, name: u32) -> Option<Cells<'_>> {
        if let Some(cells) = self.cells((Part::Attribute, name)) {
            return Some(cells);
        }
        let Column::Rest(rest) = self.column((Part::Rest, 0))? else {
            return None;
        };
        let (_, range) = rest.names.iter().find(|(other, _)| *other == name)?;
        Some(Cells {
            places: Cow::Owned(Places::of(
                self.rows,
                &rest.rows[range.clone()],
                range.start,
            )),
            data: Data::Values(&rest.values),
        })
    }

    /// The event name that a compact record leaves out.
    fn implied_event(&self, row: usize) -> bool {
        self.implied_events()(row)
    }
    fn implied_events(&self) -> impl Fn(usize) -> bool + '_ {
        let masks = self.numbers(Part::Compact);
        move |row| masks(row).is_some_and(|mask| mask & u64::from(compact::EVENT) != 0)
    }

    fn level(&self, row: usize) -> Severity {
        self.levels()(row)
    }
    fn levels(&self) -> impl Fn(usize) -> Severity + '_ {
        let numbers = self.numbers(Part::Severity);
        let texts = self.column((Part::SeverityText, 0));
        move |row| {
            if let Some(number) = numbers(row).filter(|&n| n > 0) {
                return severity_from_number(number as u8);
            }
            let Some(Column::Texts(places, texts)) = texts else {
                return Severity::Info;
            };
            let text = places.get(row).map(|at| texts.get(at));
            text.and_then(|text| std::str::from_utf8(text).ok())
                .and_then(|text| Severity::parse(&text.to_ascii_lowercase()))
                .unwrap_or(Severity::Info)
        }
    }
    /// The time of a row, or one that does as well if it was not read.
    fn ms(&self, row: usize) -> u64 {
        self.times()(row)
    }
    fn times(&self) -> impl Fn(usize) -> u64 + '_ {
        let times = self.numbers(Part::Time);
        move |row| times(row).map_or(self.first_ms, |ns| ns / 1_000_000)
    }
}

/// Numbers of the combinations of values that rows have.
#[derive(Default)]
struct Groups {
    /// That of each row, or none while all are zero.
    all: Vec<u32>,
    /// All are below.
    size: usize,
}
impl Groups {
    /// Tell apart rows with different `codes`, which are below `size`.
    fn add(&mut self, codes: Vec<u32>, size: usize) {
        if self.all.is_empty() {
            if size <= SMALL_TABLE {
                (self.all, self.size) = (codes, size);
                return;
            }
            (self.all, self.size) = (vec![0; codes.len()], 1);
        }
        if self.size * size > SMALL_TABLE {
            self.renumber();
        }
        if self.size * size <= SMALL_TABLE {
            for (group, code) in self.all.iter_mut().zip(codes) {
                *group = *group * size as u32 + code;
            }
            self.size *= size;
            return;
        }
        let mut known = Map::with_capacity_and_hasher(codes.len(), State);
        for (group, code) in self.all.iter_mut().zip(codes) {
            let next = known.len() as u32;
            *group = *known.entry((*group, code)).or_insert(next);
        }
        self.size = known.len();
    }

    /// Use only as many numbers as there are combinations.
    fn renumber(&mut self) {
        let mut known = vec![u32::MAX; self.size];
        let mut next = 0;
        for group in &mut self.all {
            let known = &mut known[*group as usize];
            if *known == u32::MAX {
                *known = next;
                next += 1;
            }
            *group = *known;
        }
        self.size = next as usize;
    }

    /// The first of `rows` in each group and how many there are, in the order
    /// of the first ones.
    fn count(&self, rows: &[u32]) -> Vec<(u32, u64)> {
        if self.all.is_empty() {
            let first = rows.first().map(|&row| (row, rows.len() as u64));
            return first.into_iter().collect();
        }
        Self::histogram(
            self.size,
            self.all.iter().copied().zip(rows.iter().copied()),
        )
    }

    fn histogram(size: usize, groups: impl Iterator<Item = (u32, u32)>) -> Vec<(u32, u64)> {
        Self::bounded(size, size, groups).expect("at most one group per code")
    }

    fn bounded(
        size: usize,
        limit: usize,
        groups: impl Iterator<Item = (u32, u32)>,
    ) -> Option<Vec<(u32, u64)>> {
        let mut counts = vec![0_u32; size];
        let mut first = Vec::new();
        let mut groups = groups;
        for (group, row) in groups.by_ref() {
            let count = &mut counts[group as usize];
            if *count == 0 {
                if first.len() == limit {
                    return None;
                }
                first.push((row, group));
            }
            *count += 1;
            // All possible codes now have a first row, so the remaining
            // rows cannot change admission or order.
            if first.len() == size {
                break;
            }
        }
        for (group, _) in groups {
            counts[group as usize] += 1;
        }
        let counted = |(row, group): (u32, u32)| (row, u64::from(counts[group as usize]));
        Some(first.into_iter().map(counted).collect())
    }
}

/// What takes the records of a plan.
pub(super) trait Push {
    fn one(&mut self, ts_ms: u64, row: &mut RowSlots);
    /// Whether records that differ in nothing but their time can be counted.
    fn counts(&self) -> bool {
        false
    }
    fn many(&mut self, ts_ms: u64, row: &mut RowSlots, count: u64);
}

impl<'a> Columnar<'a> {
    /// `None` if lines of this segment have to be decoded.
    pub(super) fn new(
        blocks: &'a Blocks,
        current: &'a Current,
        plan: &'a PhysicalPlan,
        spec: &'a QuerySpec,
    ) -> Option<Self> {
        let footer = &*blocks.columns;
        if spec.filter.is_some()
            || current.needs_keys()
            || !blocks.is_stable()
            || spec.code.is_some() && footer.attribute("legacy.code").is_some()
        {
            return None;
        }
        // Attributes that are not searched as such, or not always.
        if spec.contains.is_some() && !searchable(footer) {
            return None;
        }
        let origins: Vec<Origin> = plan
            .logical
            .plan
            .fields
            .values()
            .map(|binding| match binding.attr.as_str() {
                "service" => Some(Origin::Service),
                "level" => Some(Origin::Level),
                "ts_ms" => Some(Origin::Time),
                "msg" => Some(Origin::Message),
                "event_name" => Some(Origin::Event),
                "trace_id" => Some(Origin::Trace),
                // Some are left out of the columns, as others imply them.
                other if vela_compute::of_span(other).is_some() => None,
                other => Origin::field(footer, other.strip_prefix("attributes.")?),
            })
            .collect::<Option<_>>()?;
        let equal = spec
            .field_equals
            .iter()
            .map(|(name, value)| Some((Origin::field(footer, name)?, value.as_str())))
            .collect::<Option<_>>()?;
        let definitions = definitions(footer)?;
        let types: Vec<Type> = plan.logical.plan.fields.values().map(|b| b.ty).collect();
        let always_valid = |slot: &usize| {
            types[*slot] == Type::String
                && match origins[*slot] {
                    Origin::Level => true,
                    Origin::Service => definitions
                        .values()
                        .all(|d| d.service.len() <= vela_compute::MAX_TEXT),
                    _ => false,
                }
        };
        let mut uncertain = (0..types.len()).filter(|slot| !always_valid(slot));
        let decisive = match (uncertain.next(), uncertain.next(), &plan.predicate) {
            (Some(slot), None, Some(test)) if plan.track.is_none() && test.tests_slot(slot) => {
                let used = plan.reductions.iter().flatten().chain(&plan.populations);
                Some(Decisive {
                    slot,
                    ty: types[slot],
                    only: !plan.keys.iter().any(|&key| usize::from(key) == slot)
                        && used.fold(0, |all, program| all | program.dependencies) & 1 << slot == 0,
                })
            }
            _ => None,
        };
        Some(Self {
            footer,
            plan,
            spec,
            decisive,
            alternatives: alternatives(plan),
            origins,
            equal,
            contains: match spec.contains.as_deref() {
                None => None,
                Some("") => return None,
                Some(needle) => Some(IgnoreCase::new(needle)),
            },
            definitions,
            blocks,
            current,
            reader: None,
        })
    }

    /// Whether a column is needed. `time` is one whether each time matters.
    fn needs(&self, (part, name): ColumnId, time: bool) -> bool {
        let origins = || self.origins.iter().chain(self.equal.iter().map(|e| &e.0));
        let any = |wanted: &[Origin]| origins().any(|origin| wanted.contains(origin));
        let search = self.contains.is_some();
        match part {
            Part::Time => time,
            Part::Severity | Part::SeverityText => {
                self.spec.min_level.is_some() || any(&[Origin::Level])
            }
            Part::BodyPlace | Part::Body | Part::SevereBody => search || any(&[Origin::Message]),
            Part::Event | Part::Compact => {
                search || self.spec.code.is_some() || any(&[Origin::Event])
            }
            Part::Trace => any(&[Origin::Trace]),
            Part::Span => search || any(&[Origin::Span]),
            Part::Definition => {
                search
                    || self.spec.service.is_some()
                    || origins()
                        .any(|origin| matches!(origin, Origin::Service | Origin::Defined(_)))
            }
            Part::Attribute => {
                search && !self.footer.names[name as usize].span
                    || any(&[Origin::Attribute(Some(name))])
            }
            Part::Rest => {
                search || origins().any(|origin| matches!(origin, Origin::Attribute(Some(_))))
            }
            _ => false,
        }
    }

    /// Whether records can be counted that differ only in time, given whether
    /// the reductions can.
    fn dense(&self, counts: bool) -> bool {
        counts && !self.origins.contains(&Origin::Time)
    }

    /// The columns of a block that have to be read.
    fn chosen(&self, number: usize, dense: bool) -> impl Iterator<Item = ColumnId> + '_ {
        let (counted, parts) = &self.footer.blocks[number];
        // Attributes have columns of their own where they are frequent.
        let equal = self.equal.iter().map(|equal| &equal.0);
        let rest = self.contains.is_some()
            || self.origins.iter().chain(equal).any(|origin| {
                matches!(origin, Origin::Attribute(Some(name))
                    if !parts.has((Part::Attribute, *name)))
            });
        let time = !dense || self.partial((counted.min_ts_ms, counted.max_ts_ms));
        parts
            .ids()
            .filter(move |&id| (id.0 != Part::Rest || rest) && self.needs(id, time))
    }

    /// About how long a block takes, in bytes of columns that take as long, if
    /// the reductions can count equal records or not.
    pub(super) fn weight(&self, number: usize, counts: bool) -> u64 {
        let parts = &self.footer.blocks[number].1;
        let mut chosen: BTreeSet<ColumnId> = self.chosen(number, self.dense(counts)).collect();
        if self.spec.min_level >= Some(Severity::Error) {
            // Hardly any record of this level has its body there.
            chosen.remove(&(Part::Body, 0));
        }
        let stored = parts.stored(|id| chosen.contains(&id));
        (stored + chosen.len() * (COLUMN + parts.rows / 2)) as u64
    }

    /// Give `push` the matching current records of a block. `None` if its lines have to
    /// be decoded, before any record was given.
    pub(super) fn block(
        &mut self,
        number: usize,
        pace: &Pacer,
        push: &mut impl Push,
    ) -> io::Result<Option<()>> {
        let footer = self.footer;
        let (counted, parts) = &footer.blocks[number];
        // Sealing refuses a line that does not decode, so each row is a record.
        // Any other record is in an older form.
        if counted.records != parts.rows as u64 {
            return Ok(None);
        }
        if parts.rows == 0 {
            return Ok(Some(()));
        }
        let bounds = (counted.min_ts_ms, counted.max_ts_ms);
        let dense = self.dense(push.counts());
        let chosen: BTreeSet<ColumnId> = self.chosen(number, dense).collect();
        let paid = |bytes| {
            if pace.batch(bytes) {
                Ok(())
            } else {
                Err(io::Error::other(vela_compute::EXHAUSTED))
            }
        };
        // Bodies are read when it is known which.
        let first = |id: ColumnId| !id.0.is_body() && chosen.contains(&id);
        paid(parts.stored(first))?;
        let mut reader = match self.reader.take() {
            Some(reader) => reader,
            None => self.blocks.open_columns()?,
        };
        let hidden = self.current.hidden_rows(self.blocks, number, &mut reader)?;
        let columns = if let Some(wanted) = &self.alternatives
            && hidden.is_empty()
            && let [Origin::Attribute(Some(name))] = self.origins.as_slice()
            && chosen.len() == 1
            && chosen.contains(&(Part::Attribute, *name))
            && shred::needs((Part::Attribute, *name), &footer.names).is_none()
            && self.contains.is_none()
            && self.equal.is_empty()
            && self.spec.service.is_none()
            && self.spec.code.is_none()
            && self.spec.min_level.is_none()
            && !self.partial(bounds)
            && self.spec.from_ms.is_none_or(|from| from <= bounds.0)
            && self.spec.to_ms.is_none_or(|to| to >= bounds.1)
            && dense
        {
            let id = (Part::Attribute, *name);
            let Some(column) = reader.attribute(footer, number, id, wanted)? else {
                self.reader = Some(reader);
                return Ok(Some(()));
            };
            // Present strings are valid. Only absent rows can show drift.
            // A single equality needs one code count, regardless of skew.
            if let [want] = wanted.as_slice()
                && let Column::Values(_, values) = &column
                && let Some(texts) = values.texts()
                && let Some(n) = texts.count_one(want)
            {
                if n > 0 {
                    let mut slots = self.plan.row();
                    slots.0[0] = S::text(want);
                    push.many(bounds.0, &mut slots, n);
                }
                if texts.len() < parts.rows {
                    push.many(
                        bounds.0,
                        &mut self.plan.row(),
                        (parts.rows - texts.len()) as u64,
                    );
                }
                self.reader = Some(reader);
                return Ok(Some(()));
            }
            // With one field and whole windows the missing rows are one
            // group. They still contribute to drift and follow their policy.
            if let Column::Values(_, values) = &column
                && let Some(texts) = values.texts()
                && texts.excludes(wanted)
            {
                let missing = parts.rows - texts.len();
                if missing > 0 {
                    push.many(bounds.0, &mut self.plan.row(), missing as u64);
                }
                self.reader = Some(reader);
                return Ok(Some(()));
            }
            vec![(id, column)]
        } else {
            reader.columns(footer, number, first)?
        };
        let mut block = Block {
            columns,
            rows: parts.rows,
            first_ms: bounds.0,
        };
        if !block.valid(self.definitions) {
            return Ok(None);
        }
        let mut rows = self.matching(&block, bounds)?;
        if !hidden.is_empty() {
            rows.retain(|row| hidden.binary_search(row).is_err());
        }
        reader.add_bodies(footer, number, &rows, paid, &mut block.columns)?;
        self.reader = Some(reader);
        if let Some(needle) = &self.contains {
            search(self.footer, self.definitions, &block, needle, &mut rows)?;
        }
        if dense
            && rows.len() == block.rows
            && !self.partial(bounds)
            && let [origin] = self.origins.as_slice()
            && let Some(cells) = match origin {
                Origin::Message => block.cells((Part::Body, 0)),
                Origin::Attribute(Some(name)) => block.cells((Part::Attribute, *name)),
                _ => None,
            }
        {
            // All present integers are valid for an integer binding. Only
            // the hits and the missing values can affect this reduction.
            if self.plan.track.is_none()
                && matches!(origin, Origin::Attribute(_))
                && self
                    .decisive
                    .as_ref()
                    .is_some_and(|field| field.ty == Type::Int)
                && let Some(predicate) = &self.plan.predicate
                && let [
                    Instruction::Load(0),
                    Instruction::Const(S::Int(want)),
                    Instruction::Apply(Code::Eq, 0, 1),
                ] = predicate.code.as_slice()
                && let Data::Values(values) = cells.data
                && let Some(ints) = values.integer_codes()
            {
                let code = crate::col::pack::zigzag(*want);
                let n = ints.iter().filter(|&&v| v == code).count();
                if n > 0 {
                    let mut slots = self.plan.row();
                    slots.0[0] = S::Int(*want);
                    push.many(bounds.0, &mut slots, n as u64);
                }
                if ints.len() < block.rows {
                    push.many(
                        bounds.0,
                        &mut self.plan.row(),
                        (block.rows - ints.len()) as u64,
                    );
                }
                return Ok(Some(()));
            }
            if let Some(groups) = cells.histogram(block.rows, self.decisive.is_some()) {
                let fields = [Some(cells)];
                let mut slots = self.plan.row();
                for (row, count) in groups {
                    self.project(&block, &fields, row as usize, &mut slots)?;
                    push.many(bounds.0, &mut slots, count);
                }
                return Ok(Some(()));
            }
        }
        let alike = if push.counts() {
            self.decide(&block, &mut rows)?
        } else {
            None
        };
        if rows.is_empty() {
            return Ok(Some(()));
        }
        let dense = dense && self.same_windows(&block, bounds, &rows);
        self.push(&block, dense, &rows, alike, push)?;
        Ok(Some(()))
    }

    /// Drop the rows that the predicate of the plan rejects for the value of
    /// the decisive field. Returns its slot if the others are alike in it.
    fn decide(&self, block: &Block, rows: &mut Vec<u32>) -> io::Result<Option<usize>> {
        let (Some(field), Some(predicate)) = (&self.decisive, &self.plan.predicate) else {
            return Ok(None);
        };
        let (slot, ty) = (field.slot, field.ty);
        let cells = match self.origins[slot] {
            Origin::Message => block.cells((Part::Body, 0)),
            Origin::Trace => block.cells((Part::Trace, 0)),
            Origin::Span => block.cells((Part::Span, 0)),
            Origin::Attribute(Some(name)) => block.attribute(name),
            _ => None,
        };
        let Some(cells) = cells else {
            return Ok(None);
        };
        let is_message = self.origins[slot] == Origin::Message;
        let has_value = |row: &u32| cells.places.get(*row as usize).is_some();
        // Only a complete dictionary of valid strings can decide all rows.
        if ty == Type::String
            && matches!(*cells.places, Places::All)
            && let Data::Texts(texts) = cells.data
            && texts.codes.is_some()
        {
            let mut results = (0..texts.distinct.len())
                .map(|i| predicate.test_text(slot, text(texts.distinct.get(i)).ok()?));
            if let Some(Some(pass)) = results.next()
                && results.all(|result| result == Some(pass))
            {
                if !pass {
                    rows.clear();
                }
                return Ok(field.only.then_some(slot));
            }
        }
        let mut alike = field.only && rows.iter().all(has_value);
        if let Data::Values(values) = cells.data
            && let Some(integer) = values.integers().filter(|_| ty == Type::Int)
        {
            let value = |row: u32| cells.places.get(row as usize).map(&integer);
            rows.retain(|&row| value(row).is_none_or(|n| predicate.test_int(slot, n)));
            return Ok(alike.then_some(slot));
        }
        cells.retain(rows, true, |value| {
            let passes = match value {
                Decoded::Text(text) if ty == Type::String => predicate.test_text(slot, &text),
                Decoded::Int(_) | Decoded::Other(_) if is_message => None,
                value => predicate.test(slot, &value.scalar().typed(ty)),
            };
            // What has no valid value is left to the policies of the plan.
            alike &= passes.is_some();
            passes.unwrap_or(true)
        })?;
        Ok(alike.then_some(slot))
    }

    /// The rows that match the query, but for its text.
    fn matching(&self, block: &Block, (first, last): (u64, u64)) -> io::Result<Vec<u32>> {
        let spec = self.spec;
        let mut rows: Vec<u32> = (0..block.rows as u32).collect();
        if spec.from_ms.is_some_and(|from| first < from) || spec.to_ms.is_some_and(|to| last > to) {
            let times = block.times();
            rows.retain(|&row| {
                let ms = times(row as usize);
                spec.from_ms.is_none_or(|from| ms >= from) && spec.to_ms.is_none_or(|to| ms <= to)
            });
        }
        if let Some(min) = spec.min_level {
            if let Some(Column::Optional(Places::All, numbers)) = block.column((Part::Severity, 0))
                && !numbers.contains(&0)
            {
                let floor = u64::from(vela_core::severity_number(min));
                rows.retain(|&row| numbers[row as usize] >= floor);
            } else {
                let levels = block.levels();
                rows.retain(|&row| levels(row as usize) >= min);
            }
        }
        if let Some(want) = &spec.service {
            let known: Map<u64, bool> = self
                .definitions
                .iter()
                .map(|(&id, def)| (id, vela_core::service_matches(&def.service, want)))
                .collect();
            let none = vela_core::service_matches(NO_SERVICE, want);
            let ids = block.numbers(Part::Definition);
            rows.retain(|&row| ids(row as usize).map_or(none, |id| known[&id]));
        }
        if let Some(code) = &spec.code {
            self.retain(
                block,
                &Origin::Event,
                &mut rows,
                |value| matches!(value, Decoded::Text(text) if text == code.as_str()),
            )?;
        }
        for (origin, expected) in &self.equal {
            self.retain(block, origin, &mut rows, |value| match value {
                Decoded::Text(text) => text == *expected,
                Decoded::Int(number) => number.to_string() == *expected,
                Decoded::Other(value) => {
                    let json = value.to_string();
                    json == *expected
                }
            })?;
        }
        Ok(rows)
    }

    /// Keep the rows whose value passes `test`, which those without one fail.
    fn retain(
        &self,
        block: &Block,
        origin: &Origin,
        rows: &mut Vec<u32>,
        mut test: impl FnMut(Decoded<'_>) -> bool,
    ) -> io::Result<()> {
        let cells = match origin {
            Origin::Span => block.cells((Part::Span, 0)),
            Origin::Attribute(Some(name)) => block.attribute(*name),
            Origin::Event => {
                let implied = test(Decoded::Text(SPAN.into()));
                let cells = block.cells((Part::Event, 0));
                let mut result = Ok(());
                let is_implied = block.implied_events();
                rows.retain(|&row| {
                    if is_implied(row as usize) {
                        return implied;
                    }
                    let value = cells.as_ref().map(|cells| cells.get(row as usize));
                    match value.transpose() {
                        Ok(value) => value.flatten().is_some_and(&mut test),
                        Err(err) => {
                            result = Err(err);
                            false
                        }
                    }
                });
                return result;
            }
            Origin::Defined(name) => {
                let mut known: Map<u64, bool> = Map::default();
                let ids = block.numbers(Part::Definition);
                rows.retain(|&row| {
                    let Some(id) = ids(row as usize) else {
                        return false;
                    };
                    *known.entry(id).or_insert_with(|| {
                        self.defined(id, name).is_some_and(|value| {
                            test(match value {
                                serde_json::Value::String(s) => Decoded::Text(s.into()),
                                other => Decoded::Other(other.clone()),
                            })
                        })
                    })
                });
                return Ok(());
            }
            _ => None,
        };
        if let Some(cells) = cells {
            cells.retain(rows, false, test)
        } else {
            rows.clear();
            Ok(())
        }
    }

    fn defined(&self, id: u64, name: &str) -> Option<&serde_json::Value> {
        self.definitions[&id].fields.get(name)
    }

    /// Give `push` these rows, or their combinations of values.
    fn push(
        &self,
        block: &Block,
        dense: bool,
        rows: &[u32],
        alike: Option<usize>,
        push: &mut impl Push,
    ) -> io::Result<()> {
        let fields: Vec<Option<Cells<'_>>> = self
            .origins
            .iter()
            .map(|origin| match origin {
                Origin::Message => block.cells((Part::Body, 0)),
                Origin::Event => block.cells((Part::Event, 0)),
                Origin::Trace => block.cells((Part::Trace, 0)),
                Origin::Span => block.cells((Part::Span, 0)),
                Origin::Attribute(Some(name)) => block.attribute(*name),
                _ => None,
            })
            .collect();
        let mut slots = self.plan.row();
        if !dense {
            for &row in rows {
                let row = row as usize;
                self.project(block, &fields, row, &mut slots)?;
                push.one(block.ms(row), &mut slots);
            }
            return Ok(());
        }
        for (row, count) in self.groups(block, &fields, rows, alike) {
            let row = row as usize;
            self.project(block, &fields, row, &mut slots)?;
            push.many(block.ms(row), &mut slots, count);
        }
        Ok(())
    }

    /// Whether the query or a window of the plan has only some times of a block.
    fn partial(&self, (first, last): (u64, u64)) -> bool {
        let wanted = (
            self.spec.from_ms.unwrap_or(0),
            self.spec.to_ms.unwrap_or(u64::MAX),
        );
        let ranges = self.plan.logical.ranges.values();
        ranges.chain([&wanted]).any(|&(from, to)| {
            let whole = from <= first && last <= to;
            !whole && first <= to && from <= last
        })
    }

    /// Whether the same windows of the plan have all of these rows.
    fn same_windows(&self, block: &Block, (first, last): (u64, u64), rows: &[u32]) -> bool {
        self.plan.logical.ranges.values().all(|&(from, to)| {
            if (from <= first && last <= to) || last < from || first > to {
                return true;
            }
            let times = block.times();
            let mut rows = rows
                .iter()
                .map(|&row| (from..=to).contains(&times(row as usize)));
            let first = rows.next();
            rows.all(|row| Some(row) == first)
        })
    }

    /// One of the rows for each combination of values, and how many rows have
    /// it, in the order of the first ones. The values of the field `alike` are
    /// not told apart.
    fn groups(
        &self,
        block: &Block,
        fields: &[Option<Cells<'_>>],
        rows: &[u32],
        alike: Option<usize>,
    ) -> Vec<(u32, u64)> {
        let mut groups = Groups::default();
        for (slot, (origin, cells)) in self.origins.iter().zip(fields).enumerate() {
            if alike == Some(slot) {
                continue;
            }
            let mut codes = match origin {
                Origin::Service | Origin::Defined(_) => {
                    let ids = block.numbers(Part::Definition);
                    let code =
                        |id: Option<u64>| id.map_or(0, |id| self.definitions[&id].number + 1);
                    let mut last = (None, code(None));
                    rows.iter()
                        .map(|&row| {
                            let id = ids(row as usize);
                            if id != last.0 {
                                last = (id, code(id));
                            }
                            last.1
                        })
                        .collect()
                }
                Origin::Level => {
                    let levels = block.levels();
                    let level = |&row: &u32| levels(row as usize) as u32;
                    rows.iter().map(level).collect()
                }
                _ => match cells {
                    Some(cells) => cells.codes(rows),
                    None if *origin == Origin::Event => vec![0; rows.len()],
                    None => continue,
                },
            };
            let mut size = codes.iter().max().map_or(0, |most| *most as usize + 1);
            if *origin == Origin::Event {
                let is_implied = block.implied_events();
                for (code, &row) in codes.iter_mut().zip(rows) {
                    if is_implied(row as usize) {
                        *code = size as u32;
                    }
                }
                size += 1;
            }
            groups.add(codes, size);
        }
        groups.count(rows)
    }

    fn project(
        &self,
        block: &Block,
        fields: &[Option<Cells<'_>>],
        row: usize,
        slots: &mut RowSlots,
    ) -> io::Result<()> {
        for ((slot, origin), cells) in slots.0.iter_mut().zip(&self.origins).zip(fields) {
            let definition = || block.number(Part::Definition, row);
            *slot = match origin {
                Origin::Service => {
                    S::text(definition().map_or(NO_SERVICE, |id| &self.definitions[&id].service))
                }
                Origin::Level => S::text(block.level(row).as_str()),
                Origin::Time => i64::try_from(block.ms(row)).map_or(S::Invalid, S::Int),
                Origin::Defined(name) => definition()
                    .and_then(|id| self.definitions[&id].fields.get(name))
                    .map_or(S::Missing, S::from_json),
                Origin::Event if block.implied_event(row) => S::text(SPAN),
                _ => {
                    let value = cells.as_ref().map(|cells| cells.get(row));
                    match value.transpose()?.flatten() {
                        Some(value) if *origin == Origin::Message => S::text(&value.message()),
                        Some(value) => value.scalar(),
                        None if *origin == Origin::Message => S::text(""),
                        None => S::Missing,
                    }
                }
            };
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dense_and_sparse_definition_ranges_require_every_id() {
        let mut state = 73_u64;
        for step in [1, 2, 5] {
            let mut definitions = Definitions::default();
            for n in 0..32 {
                definitions.insert(
                    97 + step * n,
                    Definition {
                        number: n as u32,
                        service: "a".into(),
                        fields: BTreeMap::new(),
                    },
                );
                let mut ids: Vec<_> = (0..512)
                    .map(|_| {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1);
                        97 + (state >> 32) % (n + 1) * step
                    })
                    .collect();
                for last in [97, 96, 98, 97 + step * n, 98 + step * n, u64::MAX] {
                    ids[511] = last;
                    assert_eq!(
                        known_ids(&ids, &definitions),
                        ids.iter().all(|id| definitions.contains_key(id))
                    );
                }
            }
        }
    }

    #[test]
    fn a_severity_that_is_not_text_is_left_to_the_lines() {
        for (text, valid) in [
            (&b"warn"[..], true),
            ("é".as_bytes(), true),
            (b"\xff", false),
        ] {
            let mut out = crate::col::pack::Sink::default();
            crate::col::text::texts(&mut out, &[text, b"error"]);
            let streams = out.into_streams();
            let mut input = crate::col::pack::Source::new(&streams).unwrap();
            let texts = crate::col::text::read_texts(&mut input, 2).unwrap();
            let block = Block {
                columns: vec![((Part::SeverityText, 0), Column::Texts(Places::All, texts))],
                rows: 2,
                first_ms: 0,
            };
            assert_eq!(block.valid(&Definitions::default()), valid);
        }
    }

    #[test]
    fn bounded_counts_match_first_occurrences() {
        let codes = [2, 0, 2, 1, 1, 2, 0, 0, 2];
        for end in 0..=codes.len() {
            let mut expected = Vec::new();
            for (i, code) in codes[..end].iter().enumerate() {
                if !codes[..i].contains(code) {
                    let count = codes[..end].iter().filter(|&c| c == code).count();
                    expected.push((i as u32 * 3, count as u64));
                }
            }
            for limit in 0..=4 {
                for size in [3, 5] {
                    let groups = codes[..end].iter().copied().zip((0..).step_by(3));
                    assert_eq!(
                        Groups::bounded(size, limit, groups).as_ref(),
                        (expected.len() <= limit).then_some(&expected)
                    );
                }
            }
        }
    }

    #[test]
    fn groups_are_the_combinations_in_the_order_of_their_first_rows() {
        let mut state = 5_u64;
        let mut random = move |below: u32| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % u64::from(below)) as u32
        };
        for sizes in [
            &[][..],
            &[1],
            &[7],
            &[20_000],
            &[1, 5, 1],
            &[3, 200, 9],
            &[200, 200],
            &[4000, 30, 6, 2],
            &[2, 20_000, 3],
            &[20_000, 20_000],
        ] {
            for count in [0, 1, 2, 900] {
                let rows: Vec<u32> = (0..count).map(|row| row * 3).collect();
                let mut keys = vec![Vec::new(); rows.len()];
                let mut groups = Groups::default();
                for &size in sizes {
                    // Often the same few.
                    let codes: Vec<u32> = rows
                        .iter()
                        .map(|_| [random(size), random(size.min(3))][random(2) as usize])
                        .collect();
                    for (key, &code) in keys.iter_mut().zip(&codes) {
                        key.push(code);
                    }
                    groups.add(codes, size as usize);
                }
                let mut wanted: Vec<(&[u32], u32, u64)> = Vec::new();
                for (key, &row) in keys.iter().zip(&rows) {
                    match wanted.iter_mut().find(|group| group.0 == key) {
                        Some(group) => group.2 += 1,
                        None => wanted.push((key, row, 1)),
                    }
                }
                let wanted: Vec<_> = wanted.iter().map(|group| (group.1, group.2)).collect();
                assert_eq!(groups.count(&rows), wanted, "{sizes:?} {count}");
            }
        }
    }
}
