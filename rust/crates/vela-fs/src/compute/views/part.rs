//! One part of a view: rows of records that agree in all that the view keeps, as
//! they are built, written and read.

use super::{FsError, Name, VERSION, View};
use crate::fs_security::{self, EvidenceAccess};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;
use vela_compute::{Pacer, Scalar as S};

const MAX_PART: usize = 64 << 20;

/// A value of a field, or what the records of a row have of a measure.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Cell {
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
    /// The kind of a measured value.
    fn kind(value: &S) -> Self {
        match value {
            S::Missing => Self::Missing,
            S::Int(_) => Self::Ints,
            S::Double(x) if x.is_finite() => Self::Doubles,
            _ => Self::Invalid,
        }
    }
    pub(super) fn scalar(&self) -> S {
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

/// A sum of measured numbers.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Sum {
    /// Exact.
    Ints(i128),
    /// In the order of the records, and then of the parts.
    Doubles(f64),
}
impl Sum {
    fn add(&mut self, other: Self) {
        match (self, other) {
            // 2^63 records of 2^63 are out of reach.
            (Self::Ints(a), Self::Ints(b)) => *a += b,
            (Self::Doubles(a), Self::Doubles(b)) => *a += b,
            // The numbers of a row are of one kind.
            _ => {}
        }
    }
    #[must_use]
    pub fn as_f64(self) -> f64 {
        match self {
            Self::Ints(sum) => sum as f64,
            Self::Doubles(sum) => sum,
        }
    }
}

/// The numbers of a measure in the records of a row.
struct Tally {
    sum: Sum,
    min: S,
    max: S,
    /// How many are above bound `i - 1` and not above bound `i`, for each `i` that
    /// has any, which rise.
    buckets: Vec<(u8, u64)>,
}
impl Tally {
    /// Of one number. `None` if the value is none.
    fn of(value: &S, limits: &[f64]) -> Option<Self> {
        let (sum, bucket) = match *value {
            S::Double(x) if x.is_finite() => (Sum::Doubles(x), limits.partition_point(|b| *b < x)),
            // Exact beyond 2^53, as in a reduction.
            S::Int(n) => {
                let n = i128::from(n);
                let below = |b: &f64| (b.floor() as i128) < n;
                (Sum::Ints(n), limits.partition_point(below))
            }
            _ => return None,
        };
        Some(Self {
            sum,
            min: value.clone(),
            max: value.clone(),
            buckets: vec![(bucket as u8, 1)],
        })
    }
    fn merge(&mut self, other: Self) {
        self.sum.add(other.sum);
        for (bucket, n) in other.buckets {
            match self.buckets.binary_search_by_key(&bucket, |own| own.0) {
                Ok(at) => self.buckets[at].1 += n,
                Err(at) => self.buckets.insert(at, (bucket, n)),
            }
        }
        if other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }
    }
}

/// The rows of a part by their step and cells.
#[derive(Default)]
pub(super) struct Rows(BTreeMap<(u64, Vec<Cell>), Counted>);
/// How many records there are, and the numbers of each measure.
type Counted = (u64, Vec<Option<Tally>>);
impl Rows {
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }
    /// Add a record with these values of the fields and then of the measures.
    pub(super) fn add(&mut self, view: &View, t: u64, slots: &[S]) {
        let (fields, measured) = slots.split_at(slots.len() - view.measures.len());
        let kinds = measured.iter().map(Cell::kind);
        let cells = fields.iter().map(Cell::of).chain(kinds).collect();
        let tallies = measured.iter().zip(view.measures.values());
        let tallies = tallies.map(|(value, limits)| Tally::of(value, limits));
        self.count((t - t % view.step_ms, cells), (1, tallies.collect()));
    }
    fn count(&mut self, key: (u64, Vec<Cell>), (n, tallies): Counted) {
        use std::collections::btree_map::Entry;
        match self.0.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert((n, tallies));
            }
            Entry::Occupied(mut entry) => {
                let (sum, own) = entry.get_mut();
                *sum += n;
                for (own, other) in own.iter_mut().zip(tallies) {
                    if let (Some(own), Some(other)) = (own, other) {
                        own.merge(other);
                    }
                }
            }
        }
    }
    pub(super) fn merge(&mut self, other: &Table) {
        let mut numbers = vec![0; other.measures.len()];
        for row in 0..other.len() {
            let cell = |column: &Vec<u32>| other.values[column[row] as usize].clone();
            let cells = other.cells.iter().map(cell).collect();
            let tallies = other.measures.iter().zip(&mut numbers).map(|(m, at)| {
                (m.rows.get(*at) == Some(&(row as u32))).then(|| {
                    let number = *at;
                    *at += 1;
                    let extreme = |at: u32| other.values[at as usize].scalar();
                    Tally {
                        sum: m.sums[number],
                        min: extreme(m.min[number]),
                        max: extreme(m.max[number]),
                        buckets: m.buckets(number).to_vec(),
                    }
                })
            });
            let counted = (other.counts[row], tallies.collect());
            self.count((other.steps[row], cells), counted);
        }
    }
    /// As they are written and read.
    pub(super) fn table(&self, view: &View) -> Table {
        let mut places = BTreeMap::new();
        for ((_, cells), (_, tallies)) in &self.0 {
            let extremes = tallies.iter().flatten().flat_map(|t| [&t.min, &t.max]);
            for cell in cells.iter().cloned().chain(extremes.map(Cell::of)) {
                places.insert(cell, 0_u32);
            }
        }
        for (i, place) in places.values_mut().enumerate() {
            *place = i as u32;
        }
        let (fields, measures) = (view.fields.len(), view.measures.len());
        let mut table = Table {
            raw_sha256: None,
            values: places.keys().cloned().collect(),
            steps: self.0.keys().map(|(step, _)| *step).collect(),
            cells: vec![Vec::with_capacity(self.0.len()); fields + measures],
            counts: self.0.values().map(|(n, _)| *n).collect(),
            measures: vec![Measure::default(); measures],
        };
        for (row, ((_, cells), (_, tallies))) in self.0.iter().enumerate() {
            for (column, cell) in table.cells.iter_mut().zip(cells) {
                column.push(places[cell]);
            }
            for (measure, tally) in table.measures.iter_mut().zip(tallies) {
                let Some(tally) = tally else { continue };
                measure.rows.push(row as u32);
                measure.sums.push(tally.sum);
                measure.min.push(places[&Cell::of(&tally.min)]);
                measure.max.push(places[&Cell::of(&tally.max)]);
                measure.all.extend(&tally.buckets);
                measure.ends.push(measure.all.len());
            }
        }
        table
    }
}

/// What a part starts with, as a line of JSON. Then come these columns of its rows,
/// all of numbers of seven bits a byte, the low ones first:
/// - the step, as a difference from the row before
/// - each cell, as an index into `values`
/// - how many records there are
/// - of each measure, for the rows that have numbers:
///   - the sum: of integers with its sign in the lowest bit, of doubles their bits
///     with the bytes in reverse
///   - the least and the largest, each as an index into `values`
///   - how many buckets have any, and for each its number, as a difference from the
///     one before, and how many are in it
#[derive(Serialize, Deserialize)]
struct Head {
    version: u32,
    name: [u64; 5],
    /// The raw lines of the segment. Without them it is of several.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    raw_sha256: Option<String>,
    rows: usize,
    /// The bytes of each column, so that a reader can leave some out.
    columns: Vec<usize>,
    values: Vec<Cell>,
}

/// Columns of numbers.
#[derive(Default)]
struct Writer {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}
impl Writer {
    fn put(&mut self, mut n: u128) {
        while n >= 0x80 {
            self.bytes.push(n as u8 | 0x80);
            n >>= 7;
        }
        self.bytes.push(n as u8);
    }
    fn column(&mut self, numbers: impl Iterator<Item = u64>) {
        for n in numbers {
            self.put(n.into());
        }
        self.end();
    }
    fn end(&mut self) {
        self.ends.push(self.bytes.len());
    }
}
struct Reader<'a>(&'a [u8]);
impl Reader<'_> {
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
        // Most have one byte or two.
        if let [byte @ 0..0x80, rest @ ..] = self.0 {
            self.0 = rest;
            return Some((*byte).into());
        }
        if let [low, high @ 0..0x80, rest @ ..] = self.0 {
            self.0 = rest;
            return Some(u64::from(low & 0x7f) | u64::from(*high) << 7);
        }
        self.next()?.try_into().ok()
    }
    /// `n` indexes of something with this length, and nothing else.
    fn indexes(mut self, n: usize, len: usize) -> Option<Vec<u32>> {
        let index = |_| self.number().filter(|i| *i < len as u64).map(|i| i as u32);
        let all = (0..n).map(index).collect::<Option<_>>()?;
        self.0.is_empty().then_some(all)
    }
}

/// Which columns to read.
#[derive(Debug, Clone)]
pub struct Wanted {
    /// In the order of [`View::sorted`].
    pub fields: Vec<bool>,
    /// The sum and the extremes, in the order of the measures.
    pub measures: Vec<bool>,
    pub buckets: Vec<bool>,
}
impl Wanted {
    #[must_use]
    pub fn all(view: &View) -> Self {
        Self {
            fields: vec![true; view.fields.len()],
            measures: vec![true; view.measures.len()],
            buckets: vec![true; view.measures.len()],
        }
    }
}

/// Rows of records that agree in their step, in all fields and in the kind of value
/// that they have for each measure. They are in the order of their steps. The same
/// kind of records can be in several tables of a view.
#[derive(Debug, Clone)]
pub struct Table {
    pub(super) raw_sha256: Option<String>,
    pub(super) values: Vec<Cell>,
    pub steps: Vec<u64>,
    /// The fields and then the kinds of the measures, each an index into the values
    /// for each row. Empty if it was not wanted.
    pub cells: Vec<Vec<u32>>,
    /// How many records a row stands for.
    pub counts: Vec<u64>,
    pub measures: Vec<Measure>,
}

/// The numbers of a measure, for those rows whose records have some. All records of
/// such a row have one.
#[derive(Debug, Clone, Default)]
pub struct Measure {
    pub rows: Vec<u32>,
    pub sums: Vec<Sum>,
    /// As indexes into the values.
    pub min: Vec<u32>,
    pub max: Vec<u32>,
    ends: Vec<usize>,
    all: Vec<(u8, u64)>,
}
impl Measure {
    /// How many numbers are above bound `i - 1` and not above bound `i`, for each `i`
    /// that has any.
    #[must_use]
    pub fn buckets(&self, number: usize) -> &[(u8, u64)] {
        let from = number.checked_sub(1).map_or(0, |before| self.ends[before]);
        &self.all[from..self.ends[number]]
    }
}

impl Table {
    #[must_use]
    pub fn len(&self) -> usize {
        self.steps.len()
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }
    /// What the indexes of cells and extremes stand for.
    #[must_use]
    pub fn values(&self) -> Vec<S> {
        self.values.iter().map(Cell::scalar).collect()
    }

    fn encode(&self, name: Name) -> Result<Vec<u8>, FsError> {
        let mut out = Writer::default();
        let mut before = 0;
        out.column(self.steps.iter().map(|&step| {
            let more = step - before;
            before = step;
            more
        }));
        let indexes = |all: &[u32]| all.iter().map(|&i| u64::from(i)).collect::<Vec<_>>();
        for column in &self.cells {
            out.column(indexes(column).into_iter());
        }
        out.column(self.counts.iter().copied());
        for measure in &self.measures {
            for sum in &measure.sums {
                out.put(match *sum {
                    Sum::Ints(n) => (if n < 0 { !n } else { n } as u128) << 1 | u128::from(n < 0),
                    Sum::Doubles(x) => x.to_bits().swap_bytes().into(),
                });
            }
            out.end();
            out.column(indexes(&measure.min).into_iter());
            out.column(indexes(&measure.max).into_iter());
            for number in 0..measure.rows.len() {
                let buckets = measure.buckets(number);
                out.put(buckets.len() as u128);
                let mut before = 0;
                for &(bucket, n) in buckets {
                    out.put((bucket - before).into());
                    out.put(n.into());
                    before = bucket;
                }
            }
            out.end();
        }
        let starts = std::iter::once(0).chain(out.ends.iter().copied());
        let mut bytes = serde_json::to_vec(&Head {
            version: VERSION,
            name: name.numbers(),
            raw_sha256: self.raw_sha256.clone(),
            rows: self.len(),
            columns: out.ends.iter().zip(starts).map(|(e, s)| e - s).collect(),
            values: self.values.clone(),
        })?;
        bytes.push(b'\n');
        bytes.extend(out.bytes);
        Ok(bytes)
    }

    fn decode(bytes: &[u8], name: Name, view: &View, wanted: &Wanted) -> Option<Self> {
        let end = bytes.iter().position(|b| *b == b'\n')?;
        let head: Head = serde_json::from_slice(&bytes[..end]).ok()?;
        let named = name.numbers();
        // Each row has more than one byte.
        if head.version != VERSION || head.name != named || head.rows > bytes.len() {
            return None;
        }
        let (rows, values) = (head.rows, head.values);
        let mut rest = &bytes[end + 1..];
        let mut lengths = head.columns.into_iter();
        let mut column = || {
            let (column, after) = rest.split_at_checked(lengths.next()?)?;
            rest = after;
            Some(Reader(column))
        };

        let mut from = column()?;
        let mut step = 0_u64;
        let next = |_| {
            step = step.checked_add(from.number()?)?;
            step.is_multiple_of(view.step_ms).then_some(step)
        };
        let steps: Vec<u64> = (0..rows).map(next).collect::<Option<_>>()?;
        let own = wanted.measures.iter().zip(&wanted.buckets);
        let kinds = own.map(|(numbers, buckets)| *numbers || *buckets);
        let mut cells = Vec::new();
        for wanted in wanted.fields.iter().copied().chain(kinds) {
            let from = column()?;
            cells.push(if wanted {
                from.indexes(rows, values.len())?
            } else {
                Vec::new()
            });
        }
        let mut from = column()?;
        let counts = (0..rows)
            .map(|_| from.number())
            .collect::<Option<Vec<_>>>()?;
        let mut measures = Vec::new();
        for (number, limits) in view.measures.values().enumerate() {
            let kinds = &cells[view.fields.len() + number];
            let mut measure = Measure::default();
            let mut ints = Vec::new();
            for (row, &kind) in (0..).zip(kinds) {
                match values[kind as usize] {
                    Cell::Ints => ints.push(true),
                    Cell::Doubles => ints.push(false),
                    _ => continue,
                }
                measure.rows.push(row);
            }
            let (mut sums, min, max) = (column()?, column()?, column()?);
            if wanted.measures[number] {
                let sum = |ints: &bool| {
                    let n = sums.next()?;
                    Some(if *ints {
                        let half = i128::try_from(n >> 1).ok()?;
                        Sum::Ints(if n & 1 == 0 { half } else { !half })
                    } else {
                        let bits = u64::try_from(n).ok()?.swap_bytes();
                        Sum::Doubles(f64::from_bits(bits))
                    })
                };
                measure.sums = ints.iter().map(sum).collect::<Option<_>>()?;
                measure.min = min.indexes(ints.len(), values.len())?;
                measure.max = max.indexes(ints.len(), values.len())?;
                let of_kind = |(at, ints): (&u32, &bool)| match values[*at as usize] {
                    Cell::Int(_) => *ints,
                    Cell::Double(_) => !*ints,
                    _ => false,
                };
                if !measure.min.iter().zip(&ints).all(of_kind)
                    || !measure.max.iter().zip(&ints).all(of_kind)
                {
                    return None;
                }
            }
            let mut from = column()?;
            if wanted.buckets[number] {
                for _ in &ints {
                    let mut bucket = 0;
                    for _ in 0..from.number()? {
                        bucket += from.number()?;
                        if bucket > limits.len() as u64 {
                            return None;
                        }
                        measure.all.push((bucket as u8, from.number()?));
                    }
                    measure.ends.push(measure.all.len());
                }
            }
            measures.push(measure);
        }
        rest.is_empty().then_some(Self {
            raw_sha256: head.raw_sha256,
            values,
            steps,
            cells,
            counts,
            measures,
        })
    }
}

/// Write a part. Returns its size.
pub(super) fn write(
    dir: &Path,
    name: Name,
    table: &Table,
    access: EvidenceAccess,
) -> Result<u64, FsError> {
    let body = zstd::bulk::compress(&table.encode(name)?, 6)?;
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
pub(super) fn read(
    dir: &Path,
    name: Name,
    view: &View,
    wanted: &Wanted,
    pace: Option<&Pacer>,
) -> Option<Table> {
    let bytes = crate::compute::bounded(&dir.join(name.file()), MAX_PART, pace).ok()?;
    let (sum, body) = bytes.split_at_checked(32)?;
    if *sum != *Sha256::digest(body) {
        return None;
    }
    let mut plain = Vec::new();
    let from = zstd::stream::read::Decoder::new(body).ok()?;
    from.take(8 * MAX_PART as u64)
        .read_to_end(&mut plain)
        .ok()?;
    Table::decode(&plain, name, view, wanted)
}
