//! Views of a stream: its records by the fields that a view keeps, and how many
//! there are of each kind in each step of time.
//!
//! `views/<key>/` belongs to one definition, and `<key>` follows from it:
//! - `view.json` — the definition, and up to when removed records are missing
//! - `<first>-<last>-<min>-<max>.view` — the generations `first..=last`, whose
//!   records are from the times `min..=max`
//! - `<n>.none` — generation `n` has too many kinds of records to be worth it, or
//!   its part was old enough to go before its segment
//!
//! A part is made of a sealed segment, which never changes, so late records need
//! no rule: they are in a later generation. A part outlives its segment and is
//! kept as long as the view says. A query takes each generation either from a
//! part or from its records, never from both.
use super::streams::Source;
use super::{Forward, Scope, bounds, project_file};
use crate::fs_security::{self, EvidenceAccess};
use crate::{FsError, SegmentMeta, layout, store};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_compute::{
    Binding, CheckedLogicalPlan, Engine, Op, Pacer, PhysicalPlan, PlanV1, Policy, Reducer,
    RowSlots, Scalar as S, Summary, Type,
};
use vela_core::{QuerySpec, Severity};

const DIR: &str = "views";
const STATE: &str = "view.json";
const PART: &str = ".view";
const NONE: &str = ".none";
/// Of the files, and of how records become rows. Another one is another view.
const VERSION: u32 = 1;
/// This many parts without segments become one.
const MERGE: usize = 32;
/// And as long as they are no larger than this together.
const MERGED_BYTES: u64 = 1 << 20;
const MAX_PART: usize = 64 << 20;
/// A part that was merged is left for queries that have already seen its name.
const GRACE_MS: u64 = 10 * 60 * 1000;

/// What a view keeps, and for how long.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct View {
    pub name: String,
    /// As a plan names them. A plan can use them in any way.
    pub fields: Vec<String>,
    /// Numbers whose sum, extremes and distribution are kept, with the bounds
    /// of the distribution.
    #[serde(default)]
    pub measures: BTreeMap<String, Vec<f64>>,
    pub step_ms: u64,
    /// How long after its records a part is kept. `0` has no limit.
    #[serde(default)]
    pub retain_seconds: u64,
    pub max_bytes: u64,
    /// A segment with more kinds of records than this gets no part.
    pub max_rows: usize,
}

impl View {
    pub const DEFAULT_MAX_BYTES: u64 = 64 << 20;
    pub const DEFAULT_MAX_ROWS: usize = 20_000;

    /// What is wrong with it, if anything.
    pub fn validate(&self) -> Result<(), String> {
        let known = |attr: &str| {
            matches!(attr, "service" | "level" | "event_name")
                || attr
                    .strip_prefix("attributes.")
                    .is_some_and(|name| !name.is_empty())
        };
        if self.name.is_empty() || self.name.len() > 64 {
            return Err("name must have 1 to 64 bytes".into());
        }
        if self.fields.is_empty() && self.measures.is_empty() {
            return Err("a view needs fields or measures".into());
        }
        if self.fields.len() + self.measures.len() > 32 {
            return Err("a view has at most 32 fields and measures".into());
        }
        for (i, field) in self.fields.iter().enumerate() {
            if !known(field) {
                return Err(format!(
                    "`{field}` cannot be a field: use service, level, event_name or attributes.<name>"
                ));
            }
            if self.fields[..i].contains(field) || self.measures.contains_key(field) {
                return Err(format!("`{field}` is there twice"));
            }
        }
        for (attr, limits) in &self.measures {
            if attr.strip_prefix("attributes.").is_none_or(str::is_empty) {
                return Err(format!(
                    "`{attr}` cannot be a measure: use attributes.<name>"
                ));
            }
            if limits.len() > 64
                || limits.iter().any(|b| !b.is_finite())
                || limits.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(format!(
                    "the bounds of `{attr}` must be at most 64 increasing numbers"
                ));
            }
        }
        if !(1000..=86_400_000).contains(&self.step_ms) || 86_400_000 % self.step_ms != 0 {
            return Err("step must be between 1s and 1d and divide a day".into());
        }
        if self.retain_seconds != 0 && self.retain_seconds < 60 {
            return Err("max_age must be 0 or at least 60s".into());
        }
        if self.max_bytes < 1 << 20 {
            return Err("max_bytes must be at least 1 MiB".into());
        }
        if !(1..=100_000).contains(&self.max_rows) {
            return Err("max_rows must be between 1 and 100000".into());
        }
        Ok(())
    }

    /// The same for definitions whose parts are the same.
    #[must_use]
    pub fn key(&self) -> String {
        let fields: BTreeSet<_> = self.fields.iter().collect();
        let what = serde_json::json!([VERSION, fields, self.measures, self.step_ms]);
        let mut key = crate::hex(&Sha256::digest(what.to_string()));
        key.truncate(16);
        key
    }

    /// Its fields in the order of the cells of a row, before its measures.
    fn sorted(&self) -> Vec<&str> {
        let fields: BTreeSet<_> = self.fields.iter().map(String::as_str).collect();
        fields.into_iter().collect()
    }

    /// A plan that asks for all that a row has, as it is stored.
    fn projection(&self) -> PhysicalPlan {
        let attrs = self
            .sorted()
            .into_iter()
            .chain(self.measures.keys().map(String::as_str));
        let fields: BTreeMap<_, _> = attrs
            .enumerate()
            .map(|(i, attr)| {
                let binding = Binding {
                    attr: attr.to_owned(),
                    ty: Type::String,
                    missing: Policy::Unknown,
                    invalid: Policy::Unknown,
                    default: None,
                };
                (format!("f{i:03}"), binding)
            })
            .collect();
        let slots = fields.keys().cloned().zip(0..).collect();
        let count = Reducer {
            op: Op::Count,
            expr: None,
            bounds: vec![],
        };
        PhysicalPlan {
            logical: CheckedLogicalPlan {
                plan: PlanV1 {
                    burn_rate: None,
                    version: 1,
                    profile: "cel-v1".into(),
                    fields,
                    select: None,
                    track: None,
                    populations: BTreeMap::new(),
                    group_by: vec![],
                    reduce: [("n".to_owned(), count)].into(),
                    windows: BTreeMap::new(),
                    evaluation_ms: None,
                    post: BTreeMap::new(),
                    max_groups: 1,
                    memory_bytes: 1 << 20,
                },
                slots,
                outputs: BTreeMap::new(),
                ranges: [("all".to_owned(), (0, u64::MAX))].into(),
                state_bytes: 0,
                lints: vec![],
            },
            predicate: None,
            track: None,
            populations: vec![],
            keys: vec![],
            reductions: vec![None],
            post: vec![],
        }
    }
}

/// `view.json`
#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    version: u32,
    view: View,
    /// Whether new segments still get parts.
    active: bool,
    /// The newest time of records that are gone and in no part.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    uncovered_max_ms: Option<u64>,
}
impl State {
    fn read(dir: &Path) -> Option<Self> {
        let bytes = fs_security::read_regular_file_bounded(&dir.join(STATE), 256 << 10).ok()?;
        let state: Self = serde_json::from_slice(&bytes).ok()?;
        (state.version == VERSION && state.view.validate().is_ok()).then_some(state)
    }
    fn write(&self, dir: &Path, access: EvidenceAccess) -> Result<(), FsError> {
        crate::atomic_write_json_with_access(&dir.join(STATE), self, access)
    }
}

/// The name of a part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Name {
    first: u64,
    last: u64,
    min_ms: u64,
    max_ms: u64,
}
impl Name {
    fn parse(name: &str) -> Option<Self> {
        let mut numbers = name.strip_suffix(PART)?.split('-').map(|digits| {
            let valid = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
            valid.then(|| digits.parse().ok()).flatten()
        });
        let mut next = || numbers.next().flatten();
        let name = Self {
            first: next()?,
            last: next()?,
            min_ms: next()?,
            max_ms: next()?,
        };
        (numbers.next().is_none() && name.first <= name.last && name.min_ms <= name.max_ms)
            .then_some(name)
    }
    fn file(self) -> String {
        let Self {
            first,
            last,
            min_ms,
            max_ms,
        } = self;
        format!("{first:020}-{last:020}-{min_ms}-{max_ms}{PART}")
    }
    fn within(self, other: Self) -> bool {
        self != other && other.first <= self.first && self.last <= other.last
    }
}

fn size(dir: &Path, part: Name) -> u64 {
    let path = dir.join(part.file());
    path.symlink_metadata().map_or(0, |m| m.len())
}

/// The files of one view.
#[derive(Default)]
struct Files {
    parts: Vec<Name>,
    none: BTreeSet<u64>,
    /// Parts that a larger one replaces.
    merged: Vec<Name>,
}
impl Files {
    fn list(dir: &Path) -> io::Result<Self> {
        let mut all = Vec::new();
        let mut files = Self::default();
        for entry in dir.read_dir()? {
            let name = entry?.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(part) = Name::parse(name) {
                all.push(part);
            } else if let Some(n) = name.strip_suffix(NONE).and_then(|n| n.parse().ok()) {
                files.none.insert(n);
            }
        }
        // The largest of those that start with the same generation comes first.
        all.sort_unstable_by_key(|part| (part.first, std::cmp::Reverse(part.last)));
        for part in all {
            match files.parts.last() {
                Some(&last) if part.within(last) => files.merged.push(part),
                _ => files.parts.push(part),
            }
        }
        Ok(files)
    }
    fn covers(&self, n: u64) -> bool {
        self.parts.iter().any(|p| (p.first..=p.last).contains(&n))
    }
}

/// A value of a field, or what the records of a row have of a measure.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Cell {
    Missing,
    Invalid,
    Bool(bool),
    Int(i64),
    /// By its bits, so that nothing is lost or ordered in between.
    Double(u64),
    Text(Arc<str>),
    /// Kinds of measured numbers.
    Ints,
    Doubles,
}
impl Cell {
    fn of(value: &S) -> Self {
        match value {
            S::Missing => Self::Missing,
            S::Bool(b) => Self::Bool(*b),
            S::Int(n) => Self::Int(*n),
            S::Double(x) => Self::Double(x.to_bits()),
            S::String(text) => Self::Text(text.clone()),
            _ => Self::Invalid,
        }
    }
    fn scalar(&self) -> S {
        match self {
            Self::Missing => S::Missing,
            Self::Bool(b) => S::Bool(*b),
            Self::Int(n) => S::Int(*n),
            Self::Double(bits) => S::Double(f64::from_bits(*bits)),
            Self::Text(text) => S::String(text.clone()),
            Self::Invalid | Self::Ints | Self::Doubles => S::Invalid,
        }
    }
}

// `null`, `true`, `7` and `"text"` are themselves. Others are in an array.
impl Serialize for Cell {
    fn serialize<T: serde::Serializer>(&self, to: T) -> Result<T::Ok, T::Error> {
        match self {
            Self::Missing => to.serialize_unit(),
            Self::Bool(b) => to.serialize_bool(*b),
            Self::Int(n) => to.serialize_i64(*n),
            Self::Text(text) => to.serialize_str(text),
            Self::Invalid => ["x"].serialize(to),
            Self::Ints => ["i"].serialize(to),
            Self::Doubles => ["d"].serialize(to),
            Self::Double(bits) => [*bits].serialize(to),
        }
    }
}
impl<'de> Deserialize<'de> for Cell {
    fn deserialize<D: serde::Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Stored {
            Missing(()),
            Bool(bool),
            Int(i64),
            Text(Arc<str>),
            Double([u64; 1]),
            Kind([String; 1]),
        }
        Ok(match Stored::deserialize(from)? {
            Stored::Missing(()) => Self::Missing,
            Stored::Bool(b) => Self::Bool(b),
            Stored::Int(n) => Self::Int(n),
            Stored::Text(text) => Self::Text(text),
            Stored::Double([bits]) => Self::Double(bits),
            Stored::Kind([kind]) => match kind.as_str() {
                "x" => Self::Invalid,
                "i" => Self::Ints,
                "d" => Self::Doubles,
                _ => return Err(serde::de::Error::custom("unknown kind of cell")),
            },
        })
    }
}

/// The numbers of a measure in the records of a row.
struct Tally {
    /// Of integers.
    sum: Option<i128>,
    min: S,
    max: S,
    counts: Vec<u64>,
}
impl Tally {
    fn new(value: &S, limits: &[f64]) -> Self {
        Self {
            sum: matches!(value, S::Int(_)).then_some(0),
            min: value.clone(),
            max: value.clone(),
            counts: vec![0; limits.len() + 1],
        }
    }
    fn add(&mut self, value: &S, limits: &[f64]) {
        let index = match *value {
            S::Double(x) => limits.partition_point(|b| *b < x),
            // Exact beyond 2^53, as in a reduction.
            S::Int(n) => limits.partition_point(|b| (b.floor() as i128) < i128::from(n)),
            _ => return,
        };
        self.counts[index] += 1;
        if let (Some(sum), S::Int(n)) = (&mut self.sum, value) {
            // 2^63 records of 2^63 are out of reach.
            *sum += i128::from(*n);
        }
        if *value < self.min {
            self.min = value.clone();
        }
        if *value > self.max {
            self.max = value.clone();
        }
    }
    fn merge(&mut self, other: &Self) {
        for (a, b) in self.counts.iter_mut().zip(&other.counts) {
            *a += b;
        }
        self.sum = self.sum.zip(other.sum).map(|(a, b)| a + b);
        if other.min < self.min {
            self.min = other.min.clone();
        }
        if other.max > self.max {
            self.max = other.max.clone();
        }
    }
}

/// What a part starts with, as a line of JSON. Then come these columns of its rows,
/// all of numbers of seven bits a byte, the low ones first:
/// - the step, as a difference from the row before
/// - each cell, as an index into `values`
/// - how many records there are
/// - of each measure, for the rows that have numbers: the sum if they are integers,
///   with its sign in the lowest bit, the least and the largest as an index into
///   `values`, and how many there are between each two bounds
#[derive(Serialize, Deserialize)]
struct Head {
    version: u32,
    name: [u64; 4],
    /// The raw lines of the segment. Without them it is of several.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    raw_sha256: Option<String>,
    rows: usize,
    values: Vec<Cell>,
}

fn put(out: &mut Vec<u8>, mut n: u128) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}
struct Columns<'a>(&'a [u8]);
impl Columns<'_> {
    fn next(&mut self) -> Option<u128> {
        let (mut n, mut shift) = (0_u128, 0);
        loop {
            let (&byte, rest) = self.0.split_first()?;
            self.0 = rest;
            n |= u128::from(byte & 0x7f).checked_shl(shift)?;
            if byte < 0x80 {
                return Some(n);
            }
            shift += 7;
        }
    }
    fn number(&mut self) -> Option<u64> {
        self.next()?.try_into().ok()
    }
    fn index(&mut self, len: usize) -> Option<usize> {
        self.number()?.try_into().ok().filter(|i| *i < len)
    }
}

/// A part as it is read. Its rows are in the order of their steps.
struct Table {
    raw_sha256: Option<String>,
    values: Vec<Cell>,
    steps: Vec<u64>,
    /// Of each row, one after the other, as an index into `values`.
    cells: Vec<usize>,
    n: Vec<u64>,
    tallies: Vec<Option<Tally>>,
}
impl Table {
    fn decode(bytes: &[u8], name: Name, view: &View) -> Option<Self> {
        let end = bytes.iter().position(|b| *b == b'\n')?;
        let head: Head = serde_json::from_slice(&bytes[..end]).ok()?;
        let named = [name.first, name.last, name.min_ms, name.max_ms];
        // Each row has more than one byte.
        if head.version != VERSION || head.name != named || head.rows > bytes.len() {
            return None;
        }
        let (rows, values) = (head.rows, head.values);
        let mut from = Columns(&bytes[end + 1..]);
        let mut step = 0_u64;
        let steps = (0..rows)
            .map(|_| {
                step = step.checked_add(from.number()?)?;
                step.is_multiple_of(view.step_ms).then_some(step)
            })
            .collect::<Option<_>>()?;
        let (fields, measures) = (view.fields.len(), view.measures.len());
        let width = fields + measures;
        let mut cells = vec![0; rows * width];
        for column in 0..width {
            for row in 0..rows {
                cells[row * width + column] = from.index(values.len())?;
            }
        }
        let n = (0..rows).map(|_| from.number()).collect::<Option<_>>()?;
        let mut tallies: Vec<_> = (0..rows * measures).map(|_| None).collect();
        for (column, limits) in view.measures.values().enumerate() {
            for row in 0..rows {
                let ints = match values[cells[row * width + fields + column]] {
                    Cell::Ints => true,
                    Cell::Doubles => false,
                    _ => continue,
                };
                let sum = if ints {
                    let n = from.next()?;
                    let half = i128::try_from(n >> 1).ok()?;
                    Some(if n & 1 == 0 { half } else { !half })
                } else {
                    None
                };
                let mut extreme = || Some(values[from.index(values.len())?].scalar());
                let (min, max) = (extreme()?, extreme()?);
                let whole = match (&min, &max) {
                    (S::Int(_), S::Int(_)) => ints,
                    (S::Double(_), S::Double(_)) => !ints,
                    _ => false,
                };
                if !whole {
                    return None;
                }
                let counts = (0..=limits.len()).map(|_| from.number());
                tallies[row * measures + column] = Some(Tally {
                    sum,
                    min,
                    max,
                    counts: counts.collect::<Option<_>>()?,
                });
            }
        }
        from.0.is_empty().then_some(Self {
            raw_sha256: head.raw_sha256,
            values,
            steps,
            cells,
            n,
            tallies,
        })
    }

    fn rows(self) -> Rows {
        let mut rows = Rows::default();
        let measures = self.tallies.len() / self.n.len().max(1);
        let width = self.cells.len() / self.n.len().max(1);
        let mut tallies = self.tallies.into_iter();
        for (row, (step, n)) in self.steps.into_iter().zip(self.n).enumerate() {
            let cells = self.cells[row * width..][..width]
                .iter()
                .map(|i| self.values[*i].clone())
                .collect();
            let tallies = tallies.by_ref().take(measures).collect();
            rows.0.insert((step, cells), (n, tallies));
        }
        rows
    }
}

/// The rows of a part by their step and cells.
#[derive(Default)]
struct Rows(BTreeMap<(u64, Vec<Cell>), Counted>);
/// How many records there are, and the numbers of each measure.
type Counted = (u64, Vec<Option<Tally>>);
impl Rows {
    fn add(&mut self, view: &View, t: u64, slots: &[S]) {
        let fields = slots.len() - view.measures.len();
        let number = |value: &S| match value {
            S::Missing => Cell::Missing,
            S::Int(_) => Cell::Ints,
            S::Double(x) if x.is_finite() => Cell::Doubles,
            _ => Cell::Invalid,
        };
        let cells = slots[..fields]
            .iter()
            .map(Cell::of)
            .chain(slots[fields..].iter().map(number))
            .collect();
        let (n, tallies) = self
            .0
            .entry((t - t % view.step_ms, cells))
            .or_insert_with(|| {
                let measured = slots[fields..].iter().zip(view.measures.values());
                let tally = |(value, limits): (&S, &Vec<f64>)| {
                    matches!(number(value), Cell::Ints | Cell::Doubles)
                        .then(|| Tally::new(value, limits))
                };
                (0, measured.map(tally).collect())
            });
        *n += 1;
        for ((tally, value), limits) in tallies
            .iter_mut()
            .zip(&slots[fields..])
            .zip(view.measures.values())
        {
            if let Some(tally) = tally {
                tally.add(value, limits);
            }
        }
    }
    fn encode(&self, name: Name, raw_sha256: Option<String>) -> Result<Vec<u8>, FsError> {
        let mut places = BTreeMap::new();
        for ((_, cells), (_, tallies)) in &self.0 {
            let extremes = tallies.iter().flatten().flat_map(|t| [&t.min, &t.max]);
            for cell in cells.iter().cloned().chain(extremes.map(Cell::of)) {
                places.insert(cell, 0);
            }
        }
        for (i, place) in places.values_mut().enumerate() {
            *place = i as u128;
        }
        let mut out = serde_json::to_vec(&Head {
            version: VERSION,
            name: [name.first, name.last, name.min_ms, name.max_ms],
            raw_sha256,
            rows: self.0.len(),
            values: places.keys().cloned().collect(),
        })?;
        out.push(b'\n');
        let mut before = 0;
        for (step, _) in self.0.keys() {
            put(&mut out, u128::from(step - before));
            before = *step;
        }
        let (width, measures) = self
            .0
            .first_key_value()
            .map_or((0, 0), |(key, row)| (key.1.len(), row.1.len()));
        for column in 0..width {
            for (_, cells) in self.0.keys() {
                put(&mut out, places[&cells[column]]);
            }
        }
        for (n, _) in self.0.values() {
            put(&mut out, u128::from(*n));
        }
        for column in 0..measures {
            for tally in self.0.values().filter_map(|row| row.1[column].as_ref()) {
                if let Some(sum) = tally.sum {
                    let sign = u128::from(sum < 0);
                    put(
                        &mut out,
                        (if sum < 0 { !sum } else { sum } as u128) << 1 | sign,
                    );
                }
                put(&mut out, places[&Cell::of(&tally.min)]);
                put(&mut out, places[&Cell::of(&tally.max)]);
                for n in &tally.counts {
                    put(&mut out, u128::from(*n));
                }
            }
        }
        Ok(out)
    }
    fn merge(&mut self, other: Self) {
        for (key, (n, tallies)) in other.0 {
            match self.0.entry(key) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((n, tallies));
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let (sum, mine) = entry.get_mut();
                    *sum += n;
                    for (a, b) in mine.iter_mut().zip(&tallies) {
                        if let (Some(a), Some(b)) = (a, b) {
                            a.merge(b);
                        }
                    }
                }
            }
        }
    }
}

/// Write a part. Returns its size.
fn write_part(
    dir: &Path,
    name: Name,
    raw_sha256: Option<String>,
    rows: &Rows,
    access: EvidenceAccess,
) -> Result<u64, FsError> {
    let body = zstd::bulk::compress(&rows.encode(name, raw_sha256)?, 6)?;
    let path = dir.join(name.file());
    let mut temp = fs_security::create_pinned_evidence_temp_file(&path, access)?;
    let file = temp.file_mut()?;
    file.write_all(&Sha256::digest(&body))?;
    file.write_all(&body)?;
    match temp.sync_and_publish(&path)? {
        fs_security::AtomicWriteOutcome::Synced => {}
        fs_security::AtomicWriteOutcome::PublishedUnsynced(err) => return Err(err.into()),
    }
    Ok(body.len() as u64 + 32)
}

/// Read a part. `None` if it is damaged or of something else.
fn read_part(dir: &Path, name: Name, view: &View, pace: Option<&Pacer>) -> Option<Table> {
    let bytes = super::bounded(&dir.join(name.file()), MAX_PART, pace).ok()?;
    let (sum, body) = bytes.split_at_checked(32)?;
    if *sum != *Sha256::digest(body) {
        return None;
    }
    let mut plain = Vec::new();
    let from = zstd::stream::read::Decoder::new(body).ok()?;
    from.take(8 * MAX_PART as u64)
        .read_to_end(&mut plain)
        .ok()?;
    Table::decode(&plain, name, view)
}

/// The views of a stream that can be read.
fn views(stream: &Path) -> Vec<(PathBuf, State)> {
    let Ok(entries) = stream.join(DIR).read_dir() else {
        return vec![];
    };
    let mut views: Vec<_> = entries
        .flatten()
        .filter_map(|entry| Some((entry.path(), State::read(&entry.path())?)))
        .collect();
    views.sort_by(|a, b| a.0.cmp(&b.0));
    views
}

/// Make `wanted` the views of a stream, as its owner. Others keep what they
/// have, and get nothing new.
pub fn declare(stream: &Path, wanted: &[View], access: EvidenceAccess) -> Result<(), FsError> {
    let root = stream.join(DIR);
    let mut keys = BTreeSet::new();
    if !wanted.is_empty() {
        fs_security::ensure_dir_with_access(&root, access)?;
    }
    for view in wanted {
        view.validate().map_err(FsError::InvalidJob)?;
        let key = view.key();
        let dir = root.join(&key);
        let known = State::read(&dir);
        let state = State {
            version: VERSION,
            view: view.clone(),
            active: true,
            uncovered_max_ms: match &known {
                Some(known) => known.uncovered_max_ms,
                // A new view has nothing of what is already gone.
                None => crate::pruned_watermark_checked(stream)?,
            },
        };
        let same = known.is_some_and(|known| known.active && known.view == *view);
        if !same {
            fs_security::ensure_dir_with_access(&dir, access)?;
            state.write(&dir, access)?;
        }
        keys.insert(key);
    }
    for (dir, mut state) in views(stream) {
        if state.active && !keys.contains(&state.view.key()) {
            state.active = false;
            state.write(&dir, access)?;
        }
    }
    Ok(())
}

/// The highest generation that a part has. A stream that lost all its files
/// must not use it again, as its records would hide behind the part.
pub(crate) fn last_generation(stream: &Path) -> Option<u64> {
    let entries = stream.join(DIR).read_dir().ok()?;
    let files = entries
        .flatten()
        .filter_map(|entry| Files::list(&entry.path()).ok());
    files
        .filter_map(|files| {
            let parts = files.parts.into_iter().chain(files.merged);
            let none = files.none.into_iter();
            parts.map(|part| part.last).chain(none).max()
        })
        .max()
}

/// To be called before the records of generation `n` are removed for good.
/// They are at most as new as the retention watermark says.
pub(crate) fn before_removal(stream: &Path, n: u64) -> Result<(), FsError> {
    if !stream.join(DIR).exists() {
        return Ok(());
    }
    let removed = crate::pruned_watermark_checked(stream)?;
    let access = fs_security::detect_existing_dir_evidence_access(stream)?;
    for (dir, mut state) in views(stream) {
        if state.uncovered_max_ms < removed && !Files::list(&dir)?.covers(n) {
            state.uncovered_max_ms = removed;
            state.write(&dir, access)?;
        }
    }
    Ok(())
}

/// What the owner does for the views of a stream now and then: make missing
/// parts, newest first, merge small ones and remove old ones. Returns the bytes
/// that it added and removed.
pub(crate) fn maintain(
    stream: &Path,
    access: EvidenceAccess,
    now_ms: u64,
    stop: &dyn Fn() -> bool,
) -> Result<(u64, u64), FsError> {
    let (mut added, mut removed) = (0, 0);
    for (dir, state) in views(stream) {
        if state.active {
            added += fill(stream, &dir, &state.view, access, stop)?;
        }
        let (more, less) = tidy(stream, &dir, state, access, now_ms)?;
        added += more;
        removed += less;
    }
    Ok((added, removed))
}

/// The same for a stream that has no writer, which is to be called before its old
/// records are removed. `None` if `stop` came first or it has a writer after all,
/// so that nothing should be removed yet.
pub fn maintain_unopened(
    stream: &Path,
    wanted: &[View],
    retain_seconds: u64,
    access: EvidenceAccess,
    now_ms: u64,
    stop: &dyn Fn() -> bool,
) -> Result<Option<(u64, u64)>, FsError> {
    if wanted.is_empty() && !stream.join(DIR).exists() {
        return Ok(Some((0, 0)));
    }
    let _lock = match store::try_lock_stream_dir(stream) {
        Ok(lock) => lock,
        Err(FsError::StreamBusy | FsError::UnsupportedFormat(_)) => return Ok(None),
        Err(err) => return Err(err),
    };
    declare(stream, wanted, access)?;
    if !wanted.is_empty() && retain_seconds > 0 {
        // Only a sealed segment gets a part.
        let cutoff = now_ms.saturating_sub(retain_seconds.saturating_mul(1000));
        for path in layout::list(stream)?.actives {
            let old = store::summarize_active_file_checked(&path)
                .is_ok_and(|(_, known)| known.record_count > 0 && known.max_ts_ms < cutoff);
            if let Some(n) = generation(&path)
                && old
            {
                let level = crate::Policy::default().zstd_level;
                store::compress_with_access(stream, n, level, access)?;
            }
        }
    }
    let done = maintain(stream, access, now_ms, stop)?;
    Ok((!stop()).then_some(done))
}

fn fill(
    stream: &Path,
    dir: &Path,
    view: &View,
    access: EvidenceAccess,
    stop: &dyn Fn() -> bool,
) -> Result<u64, FsError> {
    let files = Files::list(dir)?;
    let lacks = |n: u64| !files.none.contains(&n) && !files.covers(n);
    let sealed = |name: &std::ffi::OsStr| match name.to_str().and_then(layout::parse_store_name) {
        Some(layout::StoreName::Index(n)) => Some(n),
        _ => None,
    };
    let mut any = false;
    for entry in stream.read_dir()? {
        any |= sealed(&entry?.file_name()).is_some_and(lacks);
    }
    if !any {
        return Ok(0);
    }
    let mut segments: Vec<_> = layout::list_for_query(stream, None)?
        .segments
        .into_iter()
        .filter_map(|(path, meta)| match generation(&path) {
            Some(n) if lacks(n) && meta.raw_prefix_sha256.is_some() => Some((n, path, meta)),
            _ => None,
        })
        .collect();
    segments.sort_unstable_by_key(|(n, ..)| std::cmp::Reverse(*n));
    let mut added = 0;
    for (n, path, meta) in segments {
        if stop() {
            break;
        }
        match build(view, &path, &meta) {
            Some((min_ms, max_ms, rows)) => {
                let name = Name {
                    first: n,
                    last: n,
                    min_ms,
                    max_ms,
                };
                added += write_part(dir, name, meta.raw_prefix_sha256, &rows, access)?;
            }
            None => skip(dir, n, access)?,
        }
    }
    Ok(added)
}

/// Make no part of this generation again.
fn skip(dir: &Path, n: u64, access: EvidenceAccess) -> Result<(), FsError> {
    let path = dir.join(format!("{n:020}{NONE}"));
    Ok(fs_security::atomic_write_evidence(&path, b"", access)?)
}

pub(super) fn generation(path: &Path) -> Option<u64> {
    match layout::parse_store_name(path.file_name()?.to_str()?)? {
        layout::StoreName::Active(n)
        | layout::StoreName::Segment(n)
        | layout::StoreName::Index(n) => Some(n),
    }
}

/// The rows of a segment. `None` if it is damaged or has too many.
fn build(view: &View, path: &Path, meta: &SegmentMeta) -> Option<(u64, u64, Rows)> {
    let plan = view.projection();
    let pace = super::fast();
    let spec = QuerySpec::default();
    let what = Scope {
        spec: &spec,
        filters: false,
        counted: false,
    };
    let keep = vec![true; meta.blocks.as_ref().map_or(0, |b| b.parts.len())];
    let all = crate::keys::Current::default();
    let source = Source::new(path, meta, &all, &keep);
    let mut rows = Rows::default();
    let (mut min_ms, mut max_ms) = (u64::MAX, 0);
    let intact = project_file(
        &source,
        &plan,
        &pace,
        what,
        &mut Forward(|t, row: &mut RowSlots| {
            if rows.0.len() <= view.max_rows {
                rows.add(view, t, &row.0);
                min_ms = min_ms.min(t);
                max_ms = max_ms.max(t);
            }
        }),
    );
    (intact && min_ms <= max_ms && rows.0.len() <= view.max_rows).then_some((min_ms, max_ms, rows))
}

fn tidy(
    stream: &Path,
    dir: &Path,
    mut state: State,
    access: EvidenceAccess,
    now_ms: u64,
) -> Result<(u64, u64), FsError> {
    let files = Files::list(dir)?;
    let view = &state.view;
    let size = |name: &Name| size(dir, *name);
    let remove = |name: &Name| -> Result<u64, FsError> {
        let len = size(name);
        std::fs::remove_file(dir.join(name.file()))?;
        Ok(len)
    };
    let (mut added, mut removed) = (0, 0);

    let mut present = BTreeSet::new();
    for entry in stream.read_dir()? {
        present.extend(generation(Path::new(&entry?.file_name())));
    }
    for n in &files.none {
        // It says nothing once the segment is gone.
        if !present.contains(n) && last_generation(stream) != Some(*n) {
            let _ = std::fs::remove_file(dir.join(format!("{n:020}{NONE}")));
        }
    }
    for part in &files.merged {
        let path = dir.join(part.file());
        let age = path
            .symlink_metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|at| at.elapsed().ok());
        if age.is_some_and(|age| age.as_millis() >= u128::from(GRACE_MS)) {
            removed += remove(part)?;
        }
    }

    // The newest part stays, as its number keeps the stream from using it again.
    let newest = files.parts.iter().map(|part| part.last).max();
    let mut old: Vec<_> = files
        .parts
        .iter()
        .filter(|p| Some(p.last) != newest)
        .collect();
    old.sort_unstable_by_key(|part| part.max_ms);
    let cutoff = match view.retain_seconds {
        0 => 0,
        seconds => now_ms.saturating_sub(seconds.saturating_mul(1000)),
    };
    let mut total: u64 = files.parts.iter().map(size).sum();
    let mut gone = Vec::new();
    for part in old {
        if part.max_ms >= cutoff && total <= view.max_bytes {
            break;
        }
        total = total.saturating_sub(size(part));
        gone.push(*part);
    }
    let there = |part: &Name| present.range(part.first..=part.last).count() > 0;
    // The records of others are still there, until `before_removal`.
    let lost = gone.iter().filter(|part| !there(part));
    if let Some(max) = lost.map(|part| part.max_ms).max()
        && state.uncovered_max_ms < Some(max)
    {
        state.uncovered_max_ms = Some(max);
        state.write(dir, access)?;
    }
    for part in &gone {
        if there(part) {
            skip(dir, part.first, access)?;
        }
        removed += remove(part)?;
    }

    // Parts of which no segment is left, next to each other.
    let mut group: Vec<Name> = Vec::new();
    let mut bytes = 0;
    for part in &files.parts {
        let len = size(part);
        // A generation in between that is still there must stay on its own.
        let joins = group
            .first()
            .is_none_or(|first| present.range(first.first..=part.last).count() == 0);
        if there(part) || gone.contains(part) || !joins || bytes + len > MERGED_BYTES {
            group.clear();
            bytes = 0;
        }
        if there(part) || gone.contains(part) || len > MERGED_BYTES / 2 {
            continue;
        }
        group.push(*part);
        bytes += len;
        if group.len() == MERGE {
            added += merge(dir, &state.view, &group, access)?;
            group.clear();
            bytes = 0;
        }
    }
    Ok((added, removed))
}

/// Make one part of several. A damaged one keeps all of them as they are.
fn merge(dir: &Path, view: &View, group: &[Name], access: EvidenceAccess) -> Result<u64, FsError> {
    let mut rows = Rows::default();
    let mut name = group[0];
    for part in group {
        let Some(more) = read_part(dir, *part, view, None) else {
            return Ok(0);
        };
        rows.merge(more.rows());
        name.last = name.last.max(part.last);
        name.min_ms = name.min_ms.min(part.min_ms);
        name.max_ms = name.max_ms.max(part.max_ms);
    }
    let added = write_part(dir, name, None, &rows, access)?;
    // The old ones wait for their time from now.
    for part in group {
        let path = dir.join(part.file());
        let file = std::fs::File::options().append(true).open(path);
        let _ = file.and_then(|file| file.set_modified(std::time::SystemTime::now()));
    }
    Ok(added)
}

/// How a view answers a plan.
struct Match {
    /// For each slot of the plan, the cell of a row.
    cells: Vec<usize>,
    service: Option<usize>,
    level: Option<usize>,
}

/// `None` if the plan needs something that the view does not have.
fn covers(view: &View, p: &PhysicalPlan, engine: &Engine<'_>, spec: &QuerySpec) -> Option<Match> {
    let plain = spec.contains.is_none()
        && spec.code.is_none()
        && spec.field_equals.is_empty()
        && spec.filter.is_none();
    if !engine.ignores_time() || !plain {
        return None;
    }
    let fields = view.sorted();
    let field = |attr: &str| fields.iter().position(|field| *field == attr);
    let mut cells = Vec::new();
    for (slot, binding) in p.logical.plan.fields.values().enumerate() {
        cells.push(if let Some(cell) = field(&binding.attr) {
            cell
        } else {
            let cell = view
                .measures
                .keys()
                .position(|attr| *attr == binding.attr)?;
            if !p.summarizes(slot, &view.measures[&binding.attr]) {
                return None;
            }
            fields.len() + cell
        });
    }
    let (service, level) = (field("service"), field("level"));
    if spec.service.is_some() && service.is_none() || spec.min_level.is_some() && level.is_none() {
        return None;
    }
    Some(Match {
        cells,
        service,
        level,
    })
}

/// Where the steps of a part are, seen from a query.
enum Place {
    Outside,
    Inside,
    /// Some records of the step can be outside and some inside.
    Across,
}
fn place(p: &PhysicalPlan, spec: &QuerySpec, step: u64, step_ms: u64) -> Place {
    let last = step + step_ms - 1;
    let within = |lo: u64, hi: u64| match (lo <= step && last <= hi, step <= hi && lo <= last) {
        (true, _) => Some(true),
        (_, false) => Some(false),
        _ => None,
    };
    let (from_ms, to_ms) = bounds(spec);
    match within(from_ms, to_ms) {
        None => return Place::Across,
        Some(false) => return Place::Outside,
        Some(true) => {}
    }
    let mut any = false;
    for &(lo, hi) in p.logical.ranges.values() {
        match within(lo, hi) {
            None => return Place::Across,
            Some(inside) => any |= inside,
        }
    }
    if any { Place::Inside } else { Place::Outside }
}

/// The view that answers for a stream.
pub(super) struct Chosen {
    dir: PathBuf,
    view: View,
    how: Match,
    files: Files,
}

/// The generations of a stream when a query began.
pub(super) struct Listed<'a> {
    /// Those that can be read instead of a part.
    pub(super) segments: BTreeMap<u64, &'a SegmentMeta>,
    /// Those that have any file.
    pub(super) present: BTreeSet<u64>,
    /// Only use parts for what is not there.
    pub(super) history_only: bool,
}

/// What a view did for a query.
#[derive(Default)]
pub(super) struct Used {
    /// Generations that are accounted for.
    pub(super) generations: BTreeSet<u64>,
    pub(super) damaged: usize,
    pub(super) reasons: Vec<String>,
}

impl Chosen {
    /// To be called after the generations were listed: of those that are not
    /// there, a part has the records.
    pub(super) fn find(
        stream: &Path,
        p: &PhysicalPlan,
        engine: &Engine<'_>,
        spec: &QuerySpec,
    ) -> Option<Self> {
        let (from_ms, to_ms) = bounds(spec);
        let mut edges = vec![from_ms, to_ms.saturating_add(1)];
        for (lo, hi) in p.logical.ranges.values() {
            edges.extend([*lo, hi.saturating_add(1)]);
        }
        views(stream)
            .into_iter()
            .filter_map(|(dir, state)| {
                let how = covers(&state.view, p, engine, spec)?;
                let files = Files::list(&dir).ok()?;
                let wanted = |part: &&Name| {
                    part.max_ms >= from_ms
                        && part.min_ms <= to_ms
                        && p.intersects(part.min_ms, part.max_ms)
                };
                let step = state.view.step_ms;
                let cut = files.parts.iter().filter(wanted).any(|part| {
                    let within = |edge: &u64| (part.min_ms..=part.max_ms).contains(edge);
                    edges.iter().any(|edge| within(edge) && edge % step != 0)
                });
                let files_of = files.parts.iter().filter(wanted);
                let bytes: u64 = files_of.map(|part| size(&dir, *part)).sum();
                // The one that lacks least, loses least at the ends of the
                // range, and is the least to read.
                let lacks = state.uncovered_max_ms.filter(|ms| *ms >= from_ms);
                let view = state.view;
                let chosen = Self {
                    dir,
                    view,
                    how,
                    files,
                };
                Some(((lacks, if cut { step } else { 0 }, bytes), chosen))
            })
            .min_by_key(|(rank, _)| *rank)
            .map(|(_, chosen)| chosen)
    }

    pub(super) fn dir(self) -> PathBuf {
        self.dir
    }

    /// Give the engine the records of all parts that fit.
    pub(super) fn push(
        &self,
        p: &PhysicalPlan,
        spec: &QuerySpec,
        pace: &Pacer,
        engine: &mut Engine<'_>,
        stream: &Listed<'_>,
    ) -> Used {
        let Listed {
            segments,
            present,
            history_only,
        } = stream;
        let mut used = Used::default();
        let (from_ms, to_ms) = bounds(spec);
        let mut across = BTreeSet::new();
        for part in &self.files.parts {
            if pace.expired() {
                break;
            }
            let gone = present.range(part.first..=part.last).count() == 0;
            let live = (part.first == part.last)
                .then(|| segments.get(&part.first))
                .flatten();
            if !gone && (*history_only || live.is_none()) {
                continue;
            }
            if part.max_ms < from_ms
                || part.min_ms > to_ms
                || !p.intersects(part.min_ms, part.max_ms)
            {
                continue;
            }
            let read = read_part(&self.dir, *part, &self.view, Some(pace)).filter(|table| {
                live.is_none_or(|meta| {
                    table.raw_sha256.is_some() && table.raw_sha256 == meta.raw_prefix_sha256
                })
            });
            let Some(table) = read else {
                used.damaged += usize::from(gone && !pace.expired());
                continue;
            };
            let mut places: Vec<(u64, Place)> = Vec::new();
            for &step in &table.steps {
                if places.last().is_none_or(|(last, _)| *last != step) {
                    places.push((step, place(p, spec, step, self.view.step_ms)));
                }
            }
            let mut crossing = places
                .iter()
                .filter(|(_, place)| matches!(place, Place::Across))
                .map(|(step, _)| *step)
                .peekable();
            // The records can still be read one by one.
            if crossing.peek().is_some() && !gone {
                continue;
            }
            across.extend(crossing);
            if self.rows(p, spec, pace, engine, &table, &places).is_none() {
                used.damaged += usize::from(gone);
                continue;
            }
            if !gone {
                used.generations.insert(part.first);
            }
        }
        if !across.is_empty() {
            let step = self.view.step_ms;
            let left_out: Vec<_> = across
                .iter()
                .take(4)
                .map(|from| format!("{from} to {}", from + step - 1))
                .collect();
            used.reasons.push(format!(
                "older data is kept in steps of {step} ms, and those only partly in the range were left out: {}{}",
                left_out.join(", "),
                if across.len() > 4 { ", ..." } else { "" }
            ));
        }
        used
    }

    /// `None`, and nothing given, if it cannot be told which rows match.
    fn rows(
        &self,
        p: &PhysicalPlan,
        spec: &QuerySpec,
        pace: &Pacer,
        engine: &mut Engine<'_>,
        table: &Table,
        places: &[(u64, Place)],
    ) -> Option<()> {
        let fields = self.view.fields.len();
        let measures = self.view.measures.len();
        let width = fields + measures;
        // Whether the records of a row match depends on two of its cells.
        let of = |row: usize, at: Option<usize>| at.map(|at| table.cells[row * width + at]);
        let who = |row| (of(row, self.how.service), of(row, self.how.level));
        let text = |value: Option<usize>| match value.map(|i| &table.values[i]) {
            Some(Cell::Text(text)) => Some(text.clone()),
            _ => None,
        };
        let mut matches = BTreeMap::new();
        if spec.service.is_some() || spec.min_level.is_some() {
            let timeless = QuerySpec {
                from_ms: None,
                to_ms: None,
                ..spec.clone()
            };
            for row in 0..table.n.len() {
                let who = who(row);
                if matches.contains_key(&who) {
                    continue;
                }
                let mut like = vela_core::LogRecord::default().into_row(None);
                if spec.service.is_some() {
                    like.service = text(who.0)?.as_ref().into();
                }
                if spec.min_level.is_some() {
                    like.level = Severity::parse(&text(who.1)?)?;
                }
                matches.insert(who, timeless.matches(&like));
            }
        }
        let all_limits: Vec<&Vec<f64>> = self.view.measures.values().collect();
        let scalars: Vec<S> = table.values.iter().map(Cell::scalar).collect();
        let mut places = places.iter().peekable();
        let mut slots = p.row();
        for (row, (step, n)) in table.steps.iter().zip(&table.n).enumerate() {
            if row % 4096 == 4095 && !pace.batch(0) {
                break;
            }
            while places.next_if(|(at, _)| at < step).is_some() {}
            let inside = matches!(places.peek(), Some((_, Place::Inside)));
            if !inside || !matches.get(&who(row)).unwrap_or(&true) {
                continue;
            }
            let mut summaries = Vec::with_capacity(self.how.cells.len());
            for (slot, &cell) in slots.0.iter_mut().zip(&self.how.cells) {
                let tally = cell.checked_sub(fields).and_then(|measure| {
                    let tally = table.tallies[row * measures + measure].as_ref()?;
                    Some((tally, all_limits[measure]))
                });
                *slot = match tally {
                    Some((tally, _)) => tally.min.clone(),
                    None => scalars[table.cells[row * width + cell]].clone(),
                };
                summaries.push(tally.map(|(tally, limits)| Summary {
                    sum: tally.sum,
                    min: &tally.min,
                    max: &tally.max,
                    counts: &tally.counts,
                    bounds: limits,
                }));
            }
            engine.push_summary(*step, &mut slots, *n, &summaries);
        }
        Some(())
    }
}

/// Up to when records are missing in a stream and in its view, or that nobody knows.
pub(super) fn uncovered(dir: &Path) -> Result<Option<u64>, ()> {
    State::read(dir)
        .map(|state| state.uncovered_max_ms)
        .ok_or(())
}

/// A view as somebody who asks for data sees it.
#[derive(Debug, Clone, Serialize)]
pub struct ViewReport {
    pub view: View,
    pub active: bool,
    /// The times that it can answer for, in milliseconds.
    pub from_ms: Option<u64>,
    pub to_ms: Option<u64>,
    /// Older records than this are missing.
    pub missing_up_to_ms: Option<u64>,
    pub parts: usize,
    pub bytes: u64,
    /// Segments without a part, mostly as they have too many kinds of records.
    pub skipped: usize,
}

/// The views of a stream.
#[must_use]
pub fn report(stream: &Path) -> Vec<ViewReport> {
    let mut reports = Vec::new();
    for (dir, state) in views(stream) {
        let Ok(files) = Files::list(&dir) else {
            continue;
        };
        reports.push(ViewReport {
            view: state.view,
            active: state.active,
            from_ms: files.parts.iter().map(|p| p.min_ms).min(),
            to_ms: files.parts.iter().map(|p| p.max_ms).max(),
            missing_up_to_ms: state.uncovered_max_ms,
            parts: files.parts.len(),
            bytes: files.parts.iter().map(|part| size(&dir, *part)).sum(),
            skipped: files.none.len(),
        });
    }
    reports
}

/// What can still be asked of times whose records are gone.
#[derive(Debug, Clone, Serialize)]
pub struct HistoryReport {
    /// The name of the directory of the stream.
    pub stream: String,
    pub fields: Vec<String>,
    /// Numbers that `sum`, `min`, `max` and `histogram` can use, with the bounds
    /// that a histogram can have. Nothing else can be done with them.
    pub measures: BTreeMap<String, Vec<f64>>,
    pub step_ms: u64,
    /// A range that starts at `from_ms` and ends at `to_ms`, or that many whole
    /// steps later or earlier, can be asked for.
    pub from_ms: u64,
    pub to_ms: u64,
    /// Up to then, records are missing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_up_to_ms: Option<u64>,
}

/// What the views of all streams below `root` can answer.
pub fn histories(
    root: &Path,
    signal: crate::SignalFilter,
    pace: &Pacer,
) -> Result<Vec<HistoryReport>, FsError> {
    let mut all = Vec::new();
    crate::visit_data_streams(root, signal, Some(pace), |stream| {
        let name = stream
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        for known in report(stream) {
            if let (Some(from_ms), Some(to_ms)) = (known.from_ms, known.to_ms) {
                let step = known.view.step_ms;
                all.push(HistoryReport {
                    stream: name.clone(),
                    fields: known.view.fields,
                    measures: known.view.measures,
                    step_ms: known.view.step_ms,
                    from_ms: from_ms / step * step,
                    to_ms: to_ms / step * step + step - 1,
                    missing_up_to_ms: known.missing_up_to_ms,
                });
            }
        }
        Ok(vec![])
    })?;
    Ok(all)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LogFsStore, Policy as StreamPolicy};
    use serde_json::json;
    use vela_core::LogRecord;

    const T0: u64 = 1_700_000_000_000;
    const ACCESS: EvidenceAccess = EvidenceAccess::Private;

    fn definition() -> View {
        View {
            name: "routes".into(),
            fields: vec!["level".into(), "attributes.route".into()],
            measures: [("attributes.ms".to_owned(), vec![10.0, 100.0])].into(),
            step_ms: 1000,
            retain_seconds: 0,
            max_bytes: 1 << 20,
            max_rows: 1000,
        }
    }

    struct Stream {
        dir: PathBuf,
        store: LogFsStore,
    }
    impl Stream {
        fn new(name: &str, view: &View) -> Self {
            let dir = std::env::temp_dir().join(format!("vela-view-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let policy = StreamPolicy {
                retain_seconds: 3600,
                ..StreamPolicy::default()
            };
            let store = LogFsStore::open(&dir, Some(policy)).unwrap();
            declare(&dir, std::slice::from_ref(view), ACCESS).unwrap();
            Self { dir, store }
        }
        /// A segment with ten records from this second on.
        fn segment(&mut self, second: u64) {
            for i in 0..10 {
                let time = (T0 + second * 1000 + i) * 1_000_000;
                let mut record = LogRecord {
                    time_unix_nano: Some(time),
                    received_unix_nano: time,
                    ..LogRecord::default()
                };
                record
                    .attributes
                    .insert("route".into(), json!(format!("/{}", i % 2)));
                record.attributes.insert("ms".into(), json!(i * 20));
                self.store.write(&record, None).unwrap();
            }
            self.store
                .maintain_report(T0 + second * 1000, true)
                .unwrap();
        }
        fn view(&self) -> PathBuf {
            views(&self.dir)[0].0.clone()
        }
        fn files(&self) -> Files {
            Files::list(&self.view()).unwrap()
        }
        /// All records, by route, and what is wrong.
        fn ask(&self) -> (Vec<serde_json::Value>, Vec<String>) {
            let plan = json!({"version": 1, "group_by": ["r"],
                "fields": {"r": {"attr": "attributes.route", "type": "string"},
                    "ms": {"attr": "attributes.ms", "type": "int"}},
                "reduce": {"n": {"op": "count"}, "sum": {"op": "sum", "expr": "ms"},
                    "h": {"op": "histogram", "expr": "ms", "bounds": [100.0]}}});
            let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
            let pace = super::super::fast();
            let out = super::super::filtered_scan(&self.dir, &plan, &pace, &QuerySpec::default())
                .unwrap();
            let values = out.results.iter().map(|r| {
                json!([
                    r.key,
                    r.values["n"].value,
                    r.values["sum"].value,
                    r.values["h"].value["counts"]
                ])
            });
            (values.collect(), out.reasons)
        }
    }
    impl Drop for Stream {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
    fn answer(segments: u64) -> Vec<serde_json::Value> {
        vec![
            json!([
                ["/0"],
                5 * segments,
                400 * segments,
                [3 * segments, 2 * segments]
            ]),
            json!([
                ["/1"],
                5 * segments,
                500 * segments,
                [3 * segments, 2 * segments]
            ]),
        ]
    }

    #[test]
    fn many_parts_without_segments_become_one() {
        let mut stream = Stream::new("merge", &definition());
        for second in 0..70 {
            stream.segment(second);
        }
        assert_eq!(stream.files().parts.len(), 70);
        assert_eq!(stream.ask(), (answer(70), vec![]));
        // All segments go, but for the last ones.
        stream
            .store
            .maintain_report(T0 + 3_600_000 + 66_000, false)
            .unwrap();
        maintain(&stream.dir, ACCESS, T0, &|| false).unwrap();
        let files = stream.files();
        assert_eq!((files.parts.len(), files.merged.len()), (2 + 2 + 4, 64));
        assert_eq!(stream.ask(), (answer(70), vec![]));
        // A larger part has all that the old ones have, with or without them.
        for part in files.merged {
            std::fs::remove_file(stream.view().join(part.file())).unwrap();
        }
        assert_eq!(stream.ask(), (answer(70), vec![]));
        // Nothing is merged or made twice.
        assert_eq!(
            maintain(&stream.dir, ACCESS, T0, &|| false).unwrap(),
            (0, 0)
        );
    }

    #[test]
    fn a_damaged_part_is_read_from_its_segment_and_missed_without() {
        let mut stream = Stream::new("damage", &definition());
        stream.segment(0);
        stream.segment(1);
        let part = stream.view().join(stream.files().parts[0].file());
        let mut bytes = std::fs::read(&part).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        std::fs::write(&part, bytes).unwrap();
        assert_eq!(stream.ask(), (answer(2), vec![]));
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        let (values, reasons) = stream.ask();
        assert_eq!(values, answer(1));
        assert_eq!(reasons, ["1 unreadable or damaged files"]);
    }

    #[test]
    fn what_no_part_has_is_missing_once_it_is_removed() {
        let pruned = ["requested range overlaps pruned data".to_owned()];
        // Too many kinds of records.
        let mut view = definition();
        view.max_rows = 1;
        let mut stream = Stream::new("varied", &view);
        stream.segment(0);
        assert_eq!(report(&stream.dir)[0].skipped, 1);
        assert_eq!(stream.ask(), (answer(1), vec![]));
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        assert_eq!(stream.ask(), (vec![], pruned.to_vec()));

        // A view that is no longer wanted keeps what it has.
        let mut stream = Stream::new("undeclared", &definition());
        stream.segment(0);
        declare(&stream.dir, &[], ACCESS).unwrap();
        stream.segment(1);
        assert_eq!(stream.files().parts.len(), 1);
        assert_eq!(stream.ask(), (answer(2), vec![]));
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        assert_eq!(stream.ask(), (answer(1), pruned.to_vec()));

        // A new view starts with what is still there.
        let mut late = definition();
        late.step_ms = 2000;
        declare(&stream.dir, &[late], ACCESS).unwrap();
        let states = views(&stream.dir);
        assert!(states.iter().all(|(_, s)| s.uncovered_max_ms.is_some()));
    }

    #[test]
    fn a_view_has_its_own_age_and_size() {
        let mut view = definition();
        view.retain_seconds = 60;
        let mut stream = Stream::new("age", &view);
        for second in 0..3 {
            stream.segment(second * 100);
        }
        // Its old parts are gone, and their records still there.
        let files = stream.files();
        assert_eq!((files.parts.len(), files.none.len()), (1, 2));
        assert_eq!(stream.ask(), (answer(3), vec![]));
        assert_eq!(
            maintain(&stream.dir, ACCESS, T0 + 200_000, &|| false).unwrap(),
            (0, 0)
        );
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        let (values, reasons) = stream.ask();
        assert_eq!(values, answer(1));
        assert_eq!(reasons, ["requested range overlaps pruned data"]);
    }

    #[test]
    fn definitions_are_checked() {
        let bad = |change: fn(&mut View)| {
            let mut view = definition();
            change(&mut view);
            view.validate().unwrap_err()
        };
        assert!(bad(|v| v.fields.push("ts_ms".into())).contains("ts_ms"));
        assert!(bad(|v| v.fields.push("level".into())).contains("twice"));
        assert!(bad(|v| v.fields.push("attributes.ms".into())).contains("twice"));
        assert!(bad(|v| v.step_ms = 7000).contains("step"));
        assert!(
            bad(|v| {
                v.measures.insert("attributes.x".into(), vec![2.0, 1.0]);
            })
            .contains("increasing")
        );
        // The order of the fields and the limits do not make another view.
        let mut same = definition();
        same.fields.reverse();
        same.retain_seconds = 60;
        assert_eq!(same.key(), definition().key());
        same.step_ms = 2000;
        assert_ne!(same.key(), definition().key());
    }
}
