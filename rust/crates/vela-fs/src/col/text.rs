//! Texts of one column: as a dictionary, as numbers or hexadecimal digits, by
//! template, or as they are. Whatever the form, the texts come back exactly.

use super::pack::{Sink, Source, numbers, read_numbers};
use super::{MAX_DECODED, damaged};
use crate::raw::fold::Map;
use std::io;

const PLAIN: u8 = 0;
const DICTIONARY: u8 = 1;
/// Lower-case hexadecimal digits, all texts of one even length.
const HEX: u8 = 2;
/// Up to 19 decimal digits, without leading zeros.
const DECIMAL: u8 = 3;
/// Decimal digits with their number.
const DIGITS: u8 = 4;
/// Templates, and what is in their places.
const TEMPLATE: u8 = 5;

/// What stands for a variable part in a template. Texts with it have none.
const PLACE: u8 = 0;
/// A template with fewer texts shares the columns of its places with others.
const OWN_PLACES: usize = 24;
/// More places than this are part of the last one.
const MAX_PLACES: usize = 40;
/// Dictionaries, templates and places are nested only so deep.
const DEPTH: u8 = 3;

/// The number of different texts among so many tells how many to expect.
const SAMPLE: usize = 64;

/// The texts of a column, one after the other.
#[derive(Debug, Default, Clone)]
pub(crate) struct Flat {
    bytes: Vec<u8>,
    ends: Vec<u32>,
}
impl Flat {
    pub(crate) fn len(&self) -> usize {
        self.ends.len()
    }
    pub(crate) fn get(&self, at: usize) -> &[u8] {
        let start = at.checked_sub(1).map_or(0, |before| self.ends[before]);
        &self.bytes[start as usize..self.ends[at] as usize]
    }
    /// An ASCII buffer has valid UTF-8 at every possible row boundary.
    pub(crate) fn ascii(&self) -> Option<&[u8]> {
        self.bytes.is_ascii().then_some(&self.bytes)
    }

    /// Search the joined bytes, but never count a match crossing a row
    /// boundary. In either case no later start in that row is needed.
    pub(crate) fn matches(&self, needle: &crate::prefilter::IgnoreCase) -> Vec<bool> {
        let mut hits = vec![false; self.len()];
        let mut start = 0;
        let mut row = 0;
        while let Some((offset, len)) = needle.find(&self.bytes[start..]) {
            let at = start + offset;
            while self.ends[row] as usize <= at {
                row += 1;
            }
            start = self.ends[row] as usize;
            hits[row] = at + len <= start;
        }
        hits
    }

    fn end(&mut self) -> io::Result<()> {
        if self.bytes.len() > MAX_DECODED {
            return Err(damaged());
        }
        self.ends.push(self.bytes.len() as u32);
        Ok(())
    }
    fn push(&mut self, text: &[u8]) -> io::Result<()> {
        // Before it grows.
        if self.bytes.len() + text.len() > MAX_DECODED {
            return Err(damaged());
        }
        self.bytes.extend(text);
        self.end()
    }
}

/// Decoded texts: equal ones are stored once if the column had a dictionary.
#[derive(Debug, Clone, Default)]
pub(crate) struct Texts {
    pub(crate) distinct: Flat,
    /// The text of each row. Without it, each row has its own.
    pub(crate) codes: Option<Vec<u32>>,
}
impl Texts {
    /// Count one value in a dictionary of valid plan strings. Do not
    /// assume a stored dictionary has no duplicates.
    pub(crate) fn count_one(&self, want: &str) -> Option<u64> {
        let codes = self.codes.as_ref()?;
        let ascii = self.distinct.bytes.is_ascii();
        let mut hit = None;
        for i in 0..self.distinct.len() {
            let bytes = self.distinct.get(i);
            if bytes.len() > vela_compute::MAX_TEXT || !ascii && std::str::from_utf8(bytes).is_err()
            {
                return None;
            }
            if bytes == want.as_bytes() && hit.replace(i as u32).is_some() {
                return None;
            }
        }
        Some(hit.map_or(0, |code| {
            codes.iter().filter(|&&c| c == code).count() as u64
        }))
    }

    pub(crate) fn excludes(&self, wanted: &[&str]) -> bool {
        if self.codes.is_none()
            && let Some(bytes) = self.distinct.ascii()
            && wanted
                .iter()
                .all(|s| memchr::memmem::find(bytes, s.as_bytes()).is_none())
        {
            let mut start = 0;
            return self.distinct.ends.iter().all(|&end| {
                let len = end - start;
                start = end;
                len as usize <= vela_compute::MAX_TEXT
            });
        }
        self.codes.is_some()
            && (0..self.distinct.len()).all(|i| {
                let bytes = self.distinct.get(i);
                bytes.len() <= vela_compute::MAX_TEXT
                    && std::str::from_utf8(bytes).is_ok_and(|s| !wanted.contains(&s))
            })
    }

    pub(crate) fn len(&self) -> usize {
        self.codes.as_ref().map_or(self.distinct.len(), Vec::len)
    }
    /// Which of the distinct texts a row has.
    pub(crate) fn code(&self, row: usize) -> u32 {
        self.codes.as_ref().map_or(row as u32, |codes| codes[row])
    }
    #[inline]
    pub(crate) fn get(&self, row: usize) -> &[u8] {
        self.distinct.get(self.code(row) as usize)
    }
    /// Add the distinct texts of `other`, and return the code of each of its
    /// rows. A text of both has the code that it has here.
    pub(crate) fn add(&mut self, other: &Self) -> io::Result<Vec<u32>> {
        const UNKNOWN: u32 = u32::MAX;
        let distinct = other.distinct.len();
        let mut known: Map<&[u8], u32> = Map::default();
        known.reserve(distinct);
        known.extend((0..distinct).map(|at| (other.distinct.get(at), UNKNOWN)));
        for at in 0..self.distinct.len() {
            if let Some(code) = known.get_mut(self.distinct.get(at))
                && *code == UNKNOWN
            {
                *code = at as u32;
            }
        }
        let mut codes = Vec::with_capacity(distinct);
        for at in 0..distinct {
            let text = other.distinct.get(at);
            let code = known.entry(text).or_insert(UNKNOWN);
            if *code == UNKNOWN {
                *code = self.distinct.len() as u32;
                self.distinct.push(text)?;
            }
            codes.push(*code);
        }
        Ok((0..other.len())
            .map(|row| codes[other.code(row) as usize])
            .collect())
    }
}

pub(crate) fn texts(out: &mut Sink, all: &[&[u8]]) {
    nested(out, all, 0);
}

fn nested(out: &mut Sink, all: &[&[u8]], depth: u8) {
    let mut codes = Vec::new();
    let mut distinct = Vec::new();
    if all.len() > 1 && depth < DEPTH {
        let mut known: Map<&[u8], u64> = Map::default();
        codes.reserve(all.len());
        for (at, &text) in all.iter().enumerate() {
            if at > 0 && all[at - 1] == text {
                codes.push(codes[at - 1]);
                continue;
            }
            if at == SAMPLE {
                // Grow once only if most are different.
                known.reserve(known.len() * (all.len() / SAMPLE));
            }
            let next = known.len() as u64;
            codes.push(*known.entry(text).or_insert_with(|| {
                distinct.push(text);
                next
            }));
        }
        // A reference has to be shorter than what it stands for.
        let saved: usize = all.iter().map(|text| text.len() + 1).sum::<usize>()
            - distinct.iter().map(|text| text.len() + 1).sum::<usize>();
        let width = usize::BITS - distinct.len().leading_zeros();
        if saved * 8 > all.len() * width as usize {
            out.byte(DICTIONARY);
            out.number(distinct.len() as u64);
            // They were just deduplicated. Only their places can repeat.
            unique(out, &distinct, depth + 1);
            numbers(out, &codes, None);
            return;
        }
    }
    unique(out, all, depth);
}

/// Write at the end of a zero-padded buffer and return the first digit.
pub(crate) fn decimal_digits(digits: &mut [u8; 20], number: u64) -> usize {
    const DECIMAL_PAIRS: [[u8; 2]; 100] = {
        let mut pairs = [[0; 2]; 100];
        let mut i = 0;
        while i < 100 {
            pairs[i] = [b'0' + (i / 10) as u8, b'0' + (i % 10) as u8];
            i += 1;
        }
        pairs
    };
    let (mut start, mut rest) = (20, number);
    while rest >= 10 {
        start -= 2;
        digits[start..start + 2].copy_from_slice(&DECIMAL_PAIRS[(rest % 100) as usize]);
        rest /= 100;
    }
    if rest > 0 || start == 20 {
        start -= 1;
        digits[start] = b'0' + rest as u8;
    }
    start
}

fn decimal(text: &[u8]) -> Option<u64> {
    if text.is_empty() || text.len() > 19 {
        return None;
    }
    text.iter().try_fold(0_u64, |n, b| {
        b.is_ascii_digit().then(|| n * 10 + u64::from(b - b'0'))
    })
}

fn unique(out: &mut Sink, all: &[&[u8]], depth: u8) {
    let Some(first) = all.first() else {
        out.byte(PLAIN);
        out.blob(Vec::new());
        numbers(out, &[], None);
        return;
    };
    if let Some(all_numbers) = all
        .iter()
        .map(|text| decimal(text))
        .collect::<Option<Vec<u64>>>()
    {
        if all.iter().all(|text| text.len() == 1 || text[0] != b'0') {
            out.byte(DECIMAL);
        } else {
            out.byte(DIGITS);
            let lens: Vec<u64> = all.iter().map(|text| text.len() as u64).collect();
            numbers(out, &lens, None);
        }
        numbers(out, &all_numbers, None);
        return;
    }
    let hex = |b: &u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
    if first.len().is_multiple_of(2)
        && first.len() >= 4
        && all
            .iter()
            .all(|text| text.len() == first.len() && text.iter().all(hex))
    {
        let digit = |b: u8| if b > b'9' { b - b'a' + 10 } else { b - b'0' };
        out.byte(HEX);
        out.number(first.len() as u64 / 2);
        out.blob(
            all.iter()
                .flat_map(|text| text.chunks_exact(2))
                .map(|pair| digit(pair[0]) << 4 | digit(pair[1]))
                .collect(),
        );
        return;
    }
    if depth < DEPTH && all.len() >= 8 && template(out, all, depth) {
        return;
    }
    out.byte(PLAIN);
    out.blob(all.concat());
    let lens: Vec<u64> = all.iter().map(|text| text.len() as u64).collect();
    numbers(out, &lens, None);
}

const WORD: u8 = 1;
const DIGIT: u8 = 2;
/// A letter that no hexadecimal number in lower case has.
const LETTER: u8 = 4;
const KINDS: [u8; 256] = {
    let mut kinds = [0; 256];
    let mut b = 0;
    while b < 256 {
        kinds[b] = match b as u8 {
            b'0'..=b'9' => WORD | DIGIT,
            b'a'..=b'f' => WORD,
            b'g'..=b'z' | b'A'..=b'Z' => WORD | LETTER,
            _ => 0,
        };
        b += 1;
    }
    kinds
};

/// Cut `text` into what stays and what varies: words with a digit, and
/// hexadecimal ones. `false` if it cannot be a template.
fn cut<'a>(text: &'a [u8], shape: &mut Vec<u8>, places: &mut Vec<&'a [u8]>) -> bool {
    shape.clear();
    places.clear();
    if memchr::memchr(PLACE, text).is_some() {
        return false;
    }
    // What stays from here on is not in the shape yet.
    let mut kept = 0;
    let mut at = 0;
    while at < text.len() {
        let start = at;
        let mut kinds = 0;
        while let Some(&b) = text.get(at) {
            let kind = KINDS[usize::from(b)];
            if kind == 0 {
                break;
            }
            kinds |= kind;
            at += 1;
        }
        let varies = kinds & DIGIT > 0 || kinds & LETTER == 0 && at - start >= 4;
        if varies && places.len() < MAX_PLACES {
            places.push(&text[start..at]);
            shape.extend_from_slice(&text[kept..start]);
            shape.push(PLACE);
            kept = at;
        }
        at += 1;
    }
    shape.extend_from_slice(&text[kept..]);
    true
}

fn template(out: &mut Sink, all: &[&[u8]], depth: u8) -> bool {
    let mut known: Map<Vec<u8>, u64> = Map::default();
    let mut codes = Vec::with_capacity(all.len());
    let mut groups: Vec<Vec<&[u8]>> = Vec::new();
    let (mut shape, mut places) = (Vec::new(), Vec::new());
    let mut varying = 0;
    for text in all {
        if !cut(text, &mut shape, &mut places) {
            return false;
        }
        varying += places.len();
        let next = known.len();
        let code = if let Some(&code) = known.get(&shape) {
            code
        } else {
            if next * 2 > all.len() {
                return false;
            }
            known.insert(shape.clone(), next as u64);
            groups.push(Vec::new());
            next as u64
        };
        codes.push(code);
        groups[code as usize].extend(&places);
    }
    if varying == 0 {
        return false;
    }
    let mut shapes: Vec<(Vec<u8>, u64)> = known.into_iter().collect();
    shapes.sort_unstable_by_key(|shape| shape.1);
    let shapes: Vec<&[u8]> = shapes.iter().map(|shape| shape.0.as_slice()).collect();
    out.byte(TEMPLATE);
    out.number(shapes.len() as u64);
    let lens: Vec<u64> = shapes.iter().map(|shape| shape.len() as u64).collect();
    out.blob(shapes.concat());
    numbers(out, &lens, None);
    numbers(out, &codes, None);
    let mut shared = Vec::new();
    for (group, shape) in groups.iter().zip(&shapes) {
        let width = memchr::memchr_iter(PLACE, shape).count();
        if width == 0 {
            continue;
        }
        if group.len() / width < OWN_PLACES {
            shared.extend(group);
            continue;
        }
        for place in 0..width {
            let column: Vec<&[u8]> = group[place..].iter().step_by(width).copied().collect();
            nested(out, &column, depth + 1);
        }
    }
    nested(out, &shared, depth + 1);
    true
}

/// `count` texts that [`texts`] stored.
pub(crate) fn read_texts(input: &mut Source<'_>, count: usize) -> io::Result<Texts> {
    read_nested(input, count, 0)
}

const PAIRS: [[u8; 2]; 256] = {
    let digits = b"0123456789abcdef";
    let mut pairs = [[0; 2]; 256];
    let mut byte = 0;
    while byte < 256 {
        pairs[byte] = [digits[byte >> 4], digits[byte & 15]];
        byte += 1;
    }
    pairs
};

fn hex_bytes<'a>(input: &mut Source<'a>, count: usize) -> io::Result<(usize, &'a [u8])> {
    let width = usize::try_from(input.number()?).map_err(|_| damaged())?;
    let bytes = input.blob()?;
    if width == 0 || Some(bytes.len()) != count.checked_mul(width) {
        return Err(damaged());
    }
    input.charge(bytes.len() * 2)?;
    if bytes.len() * 2 > MAX_DECODED {
        return Err(damaged());
    }
    Ok((width, bytes))
}

pub(super) fn selected_hex(
    input: &mut Source<'_>,
    count: usize,
    selected: impl Iterator<Item = usize>,
) -> io::Result<Option<Texts>> {
    if input.byte()? != HEX {
        return Ok(None);
    }
    input.charge(count * 4)?;
    let (width, bytes) = hex_bytes(input, count)?;
    let mut distinct = Flat::default();
    for row in selected {
        for &byte in &bytes[row * width..(row + 1) * width] {
            distinct.bytes.extend(PAIRS[usize::from(byte)]);
        }
        distinct.end()?;
    }
    Ok(Some(Texts {
        distinct,
        codes: None,
    }))
}

fn read_nested(input: &mut Source<'_>, count: usize, depth: u8) -> io::Result<Texts> {
    if depth > DEPTH {
        return Err(damaged());
    }
    let form = input.byte()?;
    if form == DICTIONARY {
        let size = usize::try_from(input.number()?).map_err(|_| damaged())?;
        if size > count {
            return Err(damaged());
        }
        let distinct = flat(read_nested(input, size, depth + 1)?)?;
        let codes = read_codes(input, count, size)?;
        return Ok(Texts {
            distinct,
            codes: Some(codes),
        });
    }
    let mut out = Flat::default();
    input.charge(count.checked_mul(4).ok_or_else(damaged)?)?;
    out.ends.reserve_exact(count);
    match form {
        PLAIN => {
            let bytes = input.blob()?;
            input.charge(bytes.len())?;
            if bytes.len() > MAX_DECODED {
                return Err(damaged());
            }
            let mut end = 0_u64;
            for len in read_numbers(input, count, None)? {
                end = end.checked_add(len).ok_or_else(damaged)?;
                if end > bytes.len() as u64 {
                    return Err(damaged());
                }
                out.ends.push(end as u32);
            }
            if end != bytes.len() as u64 {
                return Err(damaged());
            }
            out.bytes = bytes.to_vec();
        }
        HEX => {
            let (width, bytes) = hex_bytes(input, count)?;
            out.bytes.resize(bytes.len() * 2, 0);
            for (pair, &byte) in out.bytes.chunks_exact_mut(2).zip(bytes) {
                pair.copy_from_slice(&PAIRS[usize::from(byte)]);
            }
            out.ends
                .extend((1..=count).map(|at| (at * width * 2) as u32));
        }
        DECIMAL | DIGITS => {
            let lens = if form == DIGITS {
                Some(read_numbers(input, count, None)?)
            } else {
                None
            };
            let all = read_numbers(input, count, None)?;
            input.charge(count.checked_mul(20).ok_or_else(damaged)?)?;
            for (at, number) in all.into_iter().enumerate() {
                let mut digits = [b'0'; 20];
                let mut start = decimal_digits(&mut digits, number);
                if let Some(lens) = &lens {
                    let from = 20_u64.checked_sub(lens[at]).ok_or_else(damaged)? as usize;
                    if from > start {
                        return Err(damaged());
                    }
                    start = from;
                }
                out.push(&digits[start..])?;
            }
        }
        TEMPLATE => read_template(input, count, depth, &mut out)?,
        _ => return Err(damaged()),
    }
    Ok(Texts {
        distinct: out,
        codes: None,
    })
}

fn read_codes(input: &mut Source<'_>, count: usize, size: usize) -> io::Result<Vec<u32>> {
    // Keep the same stream and allocation checks, but avoid a temporary
    // vector of wide integers for short dictionary and template codes.
    if input.has_small_planes() {
        let (low, high) = super::pack::small_planes(input, count)?.ok_or_else(damaged)?;
        if high.is_empty() {
            // Reduce bytes before widening. Even the discarded rows count.
            if low
                .iter()
                .copied()
                .max()
                .is_some_and(|most| usize::from(most) >= size)
            {
                return Err(damaged());
            }
            return Ok(low.iter().map(|&lo| u32::from(lo)).collect());
        }
        let codes: Vec<_> = low
            .iter()
            .zip(high)
            .map(|(&lo, &hi)| u32::from(u16::from_le_bytes([lo, hi])))
            .collect();
        if codes
            .iter()
            .copied()
            .max()
            .is_some_and(|most| most as usize >= size)
        {
            return Err(damaged());
        }
        return Ok(codes);
    }
    if let Some(codes) = input.packed_codes(count)? {
        if codes
            .iter()
            .copied()
            .max()
            .is_some_and(|most| most as usize >= size)
        {
            return Err(damaged());
        }
        return Ok(codes);
    }
    let codes = read_numbers(input, count, None)?;
    if codes.iter().any(|&code| code >= size as u64) {
        return Err(damaged());
    }
    Ok(codes.into_iter().map(|code| code as u32).collect())
}

/// Check the whole dictionary, including codes of discarded rows, but
/// keep only the codes that will actually be used.
pub(super) fn selected_dictionary(
    input: &mut Source<'_>,
    count: usize,
    selected: &[usize],
) -> io::Result<Option<Texts>> {
    if input.byte()? != DICTIONARY {
        return Ok(None);
    }
    let size = usize::try_from(input.number()?).map_err(|_| damaged())?;
    if size > count {
        return Err(damaged());
    }
    let distinct = flat(read_nested(input, size, 1)?)?;
    let Some((low, high)) = super::pack::small_planes(input, count)? else {
        return Ok(None);
    };
    let codes = if high.is_empty() {
        if low.iter().max().is_some_and(|&n| usize::from(n) >= size) {
            return Err(damaged());
        }
        selected.iter().map(|&i| u32::from(low[i])).collect()
    } else {
        let most = low
            .iter()
            .zip(high)
            .map(|(&lo, &hi)| u16::from_le_bytes([lo, hi]))
            .max();
        if most.is_some_and(|n| usize::from(n) >= size) {
            return Err(damaged());
        }
        selected
            .iter()
            .map(|&i| u32::from(u16::from_le_bytes([low[i], high[i]])))
            .collect()
    };
    Ok(Some(Texts {
        distinct,
        codes: Some(codes),
    }))
}

/// Fixed-width lowercase hexadecimal strings, possibly dictionary coded.
struct Packed<'a> {
    width: usize,
    bytes: &'a [u8],
    codes: Option<Vec<u32>>,
}

impl<'a> Packed<'a> {
    fn read(input: &mut Source<'a>, count: usize) -> io::Result<Option<Self>> {
        let dictionary = match input.byte()? {
            HEX => None,
            DICTIONARY => {
                let size = usize::try_from(input.number()?).map_err(|_| damaged())?;
                if size > count || input.byte()? != HEX {
                    return Ok(None);
                }
                Some(size)
            }
            _ => return Ok(None),
        };
        let size = dictionary.unwrap_or(count);
        input.charge(size * 4)?;
        let (width, bytes) = hex_bytes(input, size)?;
        let codes = dictionary
            .map(|n| read_codes(input, count, n))
            .transpose()?;
        Ok(Some(Self {
            width,
            bytes,
            codes,
        }))
    }

    fn get(&self, row: usize) -> &[u8] {
        let index = self.codes.as_ref().map_or(row, |codes| codes[row] as usize);
        let start = index * self.width;
        &self.bytes[start..start + self.width]
    }
}

fn packed_key(digits: &[u8]) -> Option<Vec<u8>> {
    let digit = |b| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    };
    digits
        .chunks_exact(2)
        .map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?))
        .collect()
}

/// The selected rows all have the same trace id. Keep just one copy for
/// writing their lines. A packed column always decodes to lowercase.
pub(super) fn trace(
    input: &mut Source<'_>,
    wanted: &str,
    keep: &mut [bool],
) -> io::Result<Option<Texts>> {
    let Some(ids) = Packed::read(input, keep.len())? else {
        return Ok(None);
    };
    if ids.width != 16 || wanted.len() != 32 {
        return Ok(None);
    }
    let lower = wanted.to_ascii_lowercase();
    let Some(key) = packed_key(lower.as_bytes()) else {
        return Ok(None);
    };
    let mut distinct = Flat::default();
    distinct.push(lower.as_bytes())?;
    for (row, keep) in keep.iter_mut().enumerate() {
        *keep &= ids.get(row) == key;
    }
    Ok(Some(Texts {
        distinct,
        codes: Some(vec![0; keep.len()]),
    }))
}

/// One variable part of a common identifier shape. Length bounds also
/// prove that every decoded value would fit in a plan string.
enum Piece<'a> {
    Hex(Packed<'a>),
    Decimal(Vec<u64>),
    Plain(&'a [u8], usize),
}

impl<'a> Piece<'a> {
    fn read(input: &mut Source<'a>, count: usize) -> io::Result<Option<Self>> {
        let dictionary = input.peek()? == DICTIONARY;
        let size = if dictionary {
            input.byte()?;
            let size = usize::try_from(input.number()?).map_err(|_| damaged())?;
            if size == 0 || size > count {
                return Ok(None);
            }
            size
        } else {
            count
        };
        let mut piece = Self::values(input, size)?;
        if dictionary && let Some(field) = &mut piece {
            let codes = read_codes(input, count, size)?;
            // A miss in the whole dictionary also excludes every row.
            // Only the hex comparison below needs exact row positions.
            if let Self::Hex(ids) = field {
                ids.codes = Some(codes);
            }
        }
        Ok(piece)
    }

    fn values(input: &mut Source<'a>, count: usize) -> io::Result<Option<Self>> {
        match input.peek()? {
            HEX => Ok(Packed::read(input, count)?.map(Self::Hex)),
            DECIMAL | DIGITS => {
                input.charge(count * 24)?;
                let widths = (input.byte()? == DIGITS)
                    .then(|| read_numbers(input, count, None))
                    .transpose()?;
                let numbers = read_numbers(input, count, None)?;
                if let Some(widths) = widths {
                    for (&n, width) in numbers.iter().zip(widths) {
                        if !(1..=20).contains(&width) || width < 20 && n >= 10_u64.pow(width as u32)
                        {
                            return Err(damaged());
                        }
                    }
                }
                // Ignoring leading zeros can only turn a miss into a possible hit.
                Ok(Some(Self::Decimal(numbers)))
            }
            PLAIN => {
                input.byte()?;
                let bytes = input.blob()?;
                input.charge(count * 4 + bytes.len())?;
                let width = bytes.len() / count;
                if !bytes.len().is_multiple_of(count)
                    || !bytes.is_ascii()
                    || read_numbers(input, count, None)?
                        .iter()
                        .any(|&n| n != width as u64)
                {
                    return Ok(None);
                }
                Ok(Some(Self::Plain(bytes, width)))
            }
            _ => Ok(None),
        }
    }

    fn width(&self) -> usize {
        match self {
            Self::Hex(field) => field.width * 2,
            Self::Decimal(_) => 20,
            Self::Plain(_, width) => *width,
        }
    }
}

/// Compare a complete identifier or its parts in their stored form. An
/// unaligned hit or one in an unused dictionary entry still needs a row test.
pub(super) fn excludes(input: &mut Source<'_>, count: usize, wanted: &[&str]) -> io::Result<bool> {
    if count < OWN_PLACES {
        return Ok(false);
    }
    // Ordinary dictionaries can answer directly from their codes.
    if input.peek()? == DICTIONARY {
        return Ok(false);
    }
    // A shape consisting of just one place wraps the same words
    // again. Read each wrapper and its shared stream at its own depth.
    let mut depth = 0;
    let mut shape = &[PLACE][..];
    while shape == [PLACE] && input.peek()? == TEMPLATE {
        if depth == DEPTH {
            return Err(damaged());
        }
        depth += 1;
        input.byte()?;
        if input.number()? != 1 {
            return Ok(false);
        }
        input.charge(count * 4)?;
        shape = input.blob()?;
        if shape.len() > vela_compute::MAX_TEXT
            || !shape.is_ascii()
            || read_numbers(input, 1, None)? != [shape.len() as u64]
            || read_numbers(input, count, None)?
                .iter()
                .any(|&code| code != 0)
        {
            return Ok(false);
        }
    }
    let mut pieces = shape.split(|&b| b == PLACE).peekable();
    let prefix = pieces.next().unwrap_or_default();
    let mut len = prefix.len();
    let mut fields = Vec::new();
    while let Some(suffix) = pieces.next() {
        if depth == DEPTH && input.peek()? == DICTIONARY {
            return Err(damaged());
        }
        let Some(field) = Piece::read(input, count)? else {
            return Ok(false);
        };
        // Decimal pieces can vary in width. Only a non-digit separator
        // or the end of the value determines where they end.
        if let Piece::Decimal(_) = field
            && suffix
                .first()
                .map_or_else(|| pieces.peek().is_some(), u8::is_ascii_digit)
        {
            return Ok(false);
        }
        if fields.len() == MAX_PLACES {
            return Ok(false);
        }
        len += field.width() + suffix.len();
        fields.push((field, suffix));
    }
    if len > vela_compute::MAX_TEXT || len * count > MAX_DECODED {
        return Ok(false);
    }
    for level in (1..=depth).rev() {
        read_nested(input, 0, level)?;
    }
    'constant: for &text in wanted {
        let Some(mut rest) = text.as_bytes().strip_prefix(prefix) else {
            continue;
        };
        let mut hex = Vec::new();
        for (field, suffix) in &fields {
            let width = match field {
                Piece::Decimal(_) => rest.iter().take_while(|b| b.is_ascii_digit()).count(),
                _ => field.width(),
            };
            let Some((part, tail)) = rest.split_at_checked(width) else {
                continue 'constant;
            };
            let Some(tail) = tail.strip_prefix(*suffix) else {
                continue 'constant;
            };
            rest = tail;
            match field {
                Piece::Hex(ids) => {
                    let Some(key) = packed_key(part) else {
                        continue 'constant;
                    };
                    if memchr::memmem::find(ids.bytes, &key).is_none() {
                        continue 'constant;
                    }
                    hex.push((ids, key));
                }
                Piece::Plain(bytes, _) => {
                    if memchr::memmem::find(bytes, part).is_none() {
                        continue 'constant;
                    }
                }
                Piece::Decimal(numbers) => {
                    if width > 20 || width == 0 {
                        continue 'constant;
                    }
                    let Some(n) = part.iter().try_fold(0_u64, |n, b| {
                        n.checked_mul(10)?.checked_add(u64::from(b - b'0'))
                    }) else {
                        continue 'constant;
                    };
                    if !numbers.contains(&n) {
                        continue 'constant;
                    }
                }
            }
        }
        if rest.is_empty()
            && (0..count).any(|row| hex.iter().all(|(field, key)| field.get(row) == *key))
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[expect(
    clippy::inline_always,
    reason = "avoid a call for every template separator"
)]
#[inline(always)]
fn append(out: &mut Vec<u8>, text: &[u8]) -> io::Result<()> {
    if out.len() + text.len() > MAX_DECODED {
        return Err(damaged());
    }
    // Most template separators and decimal fields are only a few bytes.
    match text {
        [] => (),
        &[a] => out.push(a),
        &[a, b] => out.extend_from_slice(&[a, b]),
        &[a, b, c] => out.extend_from_slice(&[a, b, c]),
        &[a, b, c, d] => out.extend_from_slice(&[a, b, c, d]),
        _ => out.extend_from_slice(text),
    }
    Ok(())
}

fn read_template(
    input: &mut Source<'_>,
    count: usize,
    depth: u8,
    out: &mut Flat,
) -> io::Result<()> {
    let size = usize::try_from(input.number()?).map_err(|_| damaged())?;
    if size > count {
        return Err(damaged());
    }
    let bytes = input.blob()?;
    let mut shapes = Vec::with_capacity(size);
    let mut start = 0_usize;
    for len in read_numbers(input, size, None)? {
        let end = usize::try_from(len)
            .ok()
            .and_then(|len| len.checked_add(start));
        let end = end.ok_or_else(damaged)?;
        shapes.push(bytes.get(start..end).ok_or_else(damaged)?);
        start = end;
    }
    if start != bytes.len() {
        return Err(damaged());
    }
    let codes = read_codes(input, count, size)?;
    let mut uses = vec![0_usize; size];
    for &code in &codes {
        uses[code as usize] += 1;
    }
    let mut columns = Vec::with_capacity(size);
    let mut shared_len = 0_usize;
    let mut literals = 0_usize;
    for (shape, &uses) in shapes.iter_mut().zip(&uses) {
        let width = memchr::memchr_iter(PLACE, shape).count();
        if width > MAX_PLACES {
            return Err(damaged());
        }
        // The literal portion alone is a lower bound on the output size.
        // Reserve it once instead of repeatedly copying the growing column.
        literals = literals.saturating_add(uses.saturating_mul(shape.len() - width));
        if literals > MAX_DECODED {
            return Err(damaged());
        }
        let own = if uses < OWN_PLACES {
            shared_len += uses * width;
            Vec::new()
        } else {
            // Split a frequent shape once. Keep each suffix alongside the
            // column whose value precedes it.
            let mut pieces = shape.split(|&b| b == PLACE);
            *shape = pieces.next().unwrap_or_default();
            pieces
                .map(|suffix| Ok((read_nested(input, uses, depth + 1)?, suffix)))
                .collect::<io::Result<Vec<_>>>()?
        };
        columns.push(own);
    }
    let shared = read_nested(input, shared_len, depth + 1)?;
    if let [fields] = &mut columns[..]
        && let [(values, suffix)] = &mut fields[..]
        && shapes[0].is_empty()
        && suffix.is_empty()
    {
        *out = flat(std::mem::take(values))?;
        return Ok(());
    }
    out.bytes.reserve_exact(literals);
    // Rows use up their places in order, except that shared ones are stored
    // template by template.
    let mut next_shared = vec![0_usize; size];
    let mut at = 0;
    for (template, &uses) in uses.iter().enumerate() {
        next_shared[template] = at;
        if uses < OWN_PLACES {
            at += uses * memchr::memchr_iter(PLACE, shapes[template]).count();
        }
    }
    let mut next = vec![0_usize; size];
    for code in codes {
        let code = code as usize;
        let row = next[code];
        next[code] += 1;
        if uses[code] >= OWN_PLACES {
            append(&mut out.bytes, shapes[code])?;
            for (field, suffix) in &columns[code] {
                append(&mut out.bytes, field.get(row))?;
                append(&mut out.bytes, suffix)?;
            }
            out.end()?;
            continue;
        }
        for (place, text) in shapes[code].split(|&b| b == PLACE).enumerate() {
            if place > 0 {
                let at = next_shared[code];
                next_shared[code] += 1;
                append(&mut out.bytes, shared.get(at))?;
            }
            append(&mut out.bytes, text)?;
        }
        out.end()?;
    }
    Ok(())
}

/// The texts of a dictionary that is stored with a dictionary itself.
fn flat(texts: Texts) -> io::Result<Flat> {
    if texts.codes.is_none() {
        return Ok(texts.distinct);
    }
    let mut out = Flat::default();
    for row in 0..texts.len() {
        out.push(texts.get(row))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn round_trip(all: &[Vec<u8>]) -> usize {
        let slices: Vec<&[u8]> = all.iter().map(Vec::as_slice).collect();
        let mut out = Sink::default();
        texts(&mut out, &slices);
        let streams = out.into_streams();
        let mut input = Source::new(&streams).unwrap();
        let back = read_texts(&mut input, all.len()).unwrap();
        input.finish().unwrap();
        assert_eq!(back.len(), all.len());
        for (row, text) in all.iter().enumerate() {
            assert_eq!(back.get(row), text.as_slice(), "row {row}");
        }
        streams.iter().map(Vec::len).sum()
    }

    #[test]
    fn packed_codes_match_wide_numbers_including_short_tails() {
        for width in 1..=8 {
            let size = 1 << width;
            for count in 1..100 {
                let values: Vec<_> = (0..count).map(|i| ((i * 73 + 5) % size) as u64).collect();
                let mut out = Sink::default();
                out.main.extend([0, 0, width]);
                let mut bytes = vec![0; (count * width as usize).div_ceil(8)];
                for (i, n) in values.iter().enumerate() {
                    for j in 0..width as usize {
                        let bit = i * width as usize + j;
                        bytes[bit / 8] |= (((n >> j) & 1) as u8) << (bit % 8);
                    }
                }
                out.blob(bytes);
                let mut streams = out.into_streams();
                let read = |streams: &[Vec<u8>], size| {
                    let mut input = Source::new(streams)?;
                    let result = read_codes(&mut input, count, size)?;
                    input.finish()?;
                    io::Result::Ok(result)
                };
                let wide = read_numbers(&mut Source::new(&streams).unwrap(), count, None).unwrap();
                assert!(
                    read(&streams, size)
                        .unwrap()
                        .into_iter()
                        .map(u64::from)
                        .eq(wide)
                );
                assert!(read(&streams, *values.iter().max().unwrap() as usize).is_err());
                streams.last_mut().unwrap().pop();
                assert!(read(&streams, size).is_err());
            }
        }
    }

    #[test]
    fn short_codes_match_wide_numbers() {
        let mut seed = 1;
        let mut two_planes = 0;
        for width in 1..=16 {
            let size = 1_usize << width;
            // Most codes are small, as those of real dictionaries are. The
            // stream has byte planes only if they compress.
            let codes: Vec<_> = (0..4096)
                .map(|i| {
                    seed = crate::col::fuse::splitmix64(seed);
                    let all = if i % 8 == 1 { size as u64 } else { 2 };
                    if i == 0 { 0 } else { (seed >> 8) % all }
                })
                .collect();
            let mut out = Sink::default();
            numbers(&mut out, &codes, None);
            let streams = out.into_streams();
            if width > 8 {
                two_planes += u32::from(Source::new(&streams).unwrap().has_small_planes());
            }
            let read = |size| {
                let mut input = Source::new(&streams)?;
                let result = read_codes(&mut input, codes.len(), size)?;
                input.finish()?;
                io::Result::Ok(result)
            };
            assert!(read(*codes.iter().max().unwrap() as usize).is_err());
            assert!(
                read(size)
                    .unwrap()
                    .into_iter()
                    .map(u64::from)
                    .eq(codes.iter().copied())
            );
        }
        assert!(two_planes > 4, "{two_planes}");
    }

    #[test]
    fn joined_search_respects_every_boundary() {
        let mut state = 73_u64;
        let mut next = || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            state >> 32
        };
        let mut flat = Flat::default();
        for _ in 0..1000 {
            let bytes: Vec<_> = (0..next() % 63)
                .map(|_| b"aAbB., 0"[next() as usize % 8])
                .collect();
            flat.push(&bytes).unwrap();
        }
        for pattern in ["A", "ab", "BaB", "0.a", "A A", "xyz", "aabbab", ""] {
            let needle = crate::prefilter::IgnoreCase::new(pattern);
            let want: Vec<_> = (0..flat.len())
                .map(|i| {
                    !pattern.is_empty()
                        && flat
                            .get(i)
                            .windows(pattern.len())
                            .any(|w| w.eq_ignore_ascii_case(pattern.as_bytes()))
                })
                .collect();
            assert_eq!(flat.matches(&needle), want, "{pattern:?}");
        }
    }

    #[test]
    fn packed_comparisons_require_a_complete_valid_column() {
        let ids: Vec<_> = (0..512)
            .map(|n| format!("id-{n:08x}-{:04x}-end", 0xabcd + n % 3))
            .collect();
        let mut out = Sink::default();
        texts(
            &mut out,
            &ids.iter().map(String::as_bytes).collect::<Vec<_>>(),
        );
        let streams = out.into_streams();
        let probe = |data: &[Vec<u8>], wanted: &[&str]| {
            let mut input = Source::new(data)?;
            let absent = excludes(&mut input, ids.len(), wanted)?;
            if absent {
                input.finish()?;
            }
            io::Result::Ok(absent)
        };
        let missing = ["id-00000000-abce-end", "id-00000001-abcd-end"];
        assert!(probe(&streams, &missing).unwrap());
        for id in &ids {
            assert!(!probe(&streams, &[missing[0], id]).unwrap());
        }
        for stream in 0..streams.len() {
            let mut changed = streams.clone();
            changed[stream].pop();
            assert!(!matches!(probe(&changed, &missing), Ok(true)));
            let mut input = Source::new(&changed).unwrap();
            assert!(
                read_texts(&mut input, ids.len())
                    .and_then(|_| input.finish())
                    .is_err()
            );
        }
    }

    #[test]
    fn decimal_and_plain_pieces_never_exclude_a_present_value() {
        for make in [
            (|i| format!("/file/{i:08}/part/{}", i % 11)) as fn(u64) -> String,
            |i| format!("A{i:020}Z"),
            |i| format!("key-{i}-end"),
            |i| format!("{i:019}"),
        ] {
            let ids: Vec<_> = (0..256)
                .map(|i| make(crate::col::fuse::splitmix64(i) % 100_000_000))
                .collect();
            let mut out = Sink::default();
            texts(
                &mut out,
                &ids.iter().map(String::as_bytes).collect::<Vec<_>>(),
            );
            let streams = out.into_streams();
            let probe = |data: &[Vec<u8>], want: &str| -> io::Result<bool> {
                let mut input = Source::new(data)?;
                let absent = excludes(&mut input, ids.len(), &[want])?;
                if absent {
                    input.finish()?;
                }
                Ok(absent)
            };
            let absent = make(999_999_999);
            assert!(probe(&streams, &absent).unwrap(), "{}", ids[0]);
            for id in &ids {
                assert!(!probe(&streams, id).unwrap());
            }
            for part in 0..streams.len() {
                let mut damaged = streams.clone();
                damaged[part].pop();
                assert!(!matches!(probe(&damaged, &absent), Ok(true)));
            }
        }
    }

    #[test]
    fn dictionary_counts_require_valid_distinct_entries() {
        let mut texts = Texts {
            codes: Some(vec![0, 1, 0]),
            ..Texts::default()
        };
        texts.distinct.push(b"first").unwrap();
        texts.distinct.push("東京".as_bytes()).unwrap();
        assert_eq!(texts.count_one("first"), Some(2));
        assert_eq!(texts.count_one("東京"), Some(1));
        assert_eq!(texts.count_one("other"), Some(0));
        for invalid in [
            &b"first"[..],
            &[0xff],
            &vec![b'x'; vela_compute::MAX_TEXT + 1],
        ] {
            let mut changed = texts.clone();
            changed.distinct.push(invalid).unwrap();
            assert_eq!(changed.count_one("first"), None);
        }
    }

    fn of(all: &[&str]) -> Vec<Vec<u8>> {
        all.iter().map(|text| text.as_bytes().to_vec()).collect()
    }
    fn many(text: impl Fn(u64) -> String) -> Vec<Vec<u8>> {
        (0..3_000)
            .map(|n| text(crate::col::fuse::splitmix64(n)).into_bytes())
            .collect()
    }

    /// What [`cut`] has to return, a byte at a time.
    fn cut_slowly(text: &[u8]) -> Option<(Vec<u8>, Vec<&[u8]>)> {
        let (mut shape, mut places) = (Vec::new(), Vec::new());
        let mut at = 0;
        while at < text.len() {
            let rest = &text[at..];
            let len = rest.iter().take_while(|b| b.is_ascii_alphanumeric());
            let word = &rest[..len.count()];
            let hex = |b: &u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
            let varies =
                word.iter().any(u8::is_ascii_digit) || word.len() >= 4 && word.iter().all(hex);
            if varies && places.len() < MAX_PLACES {
                places.push(word);
                shape.push(PLACE);
            } else {
                shape.extend(word);
            }
            at += word.len();
            if let Some(&other) = text.get(at) {
                if other == PLACE {
                    return None;
                }
                shape.push(other);
                at += 1;
            }
        }
        Some((shape, places))
    }

    #[test]
    fn shapes_and_places_are_those_of_the_words() {
        let mut state = 7_u64;
        let mut random = |n: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 33) as usize % n
        };
        for round in 0..20_000 {
            let chars: &[u8] = if round % 2 == 0 {
                b"0afgzAFZ -.\xe9"
            } else {
                b"0123456789abcdef  \0"
            };
            let len = random(if round % 8 == 0 { 400 } else { 24 });
            let text: Vec<u8> = (0..len)
                // Few of the last one.
                .map(|_| chars[random(chars.len() * 8).min(chars.len() * 8 - 8) / 8])
                .collect();
            let (mut shape, mut places) = (vec![1], vec![&b"old"[..]]);
            let found = cut(&text, &mut shape, &mut places).then_some((shape, places));
            assert_eq!(found, cut_slowly(&text), "{text:?}");
        }
    }

    #[test]
    fn texts_round_trip_in_every_form() {
        round_trip(&[]);
        round_trip(&of(&[""]));
        round_trip(&of(&["", "", "a"]));
        round_trip(&of(&["0", "00", "007", "18446744073709551615", "9"]));
        round_trip(&of(&["9999999999999999999", "0", "10"]));
        round_trip(&of(&["abcd", "ABCD", "ab", "\0", "a\0b1", "é1", "1é"]));
        assert!(round_trip(&many(|n| format!("{n:016x}"))) < 3_000 * 8 + 99);
        assert!(round_trip(&many(|n| (n % 1_000).to_string())) < 3_000 * 2);
        assert!(round_trip(&many(|n| format!("{:06}", n % 1_000))) < 3_000 * 2);
        assert!(round_trip(&many(|n| ["red", "green"][n as usize % 2].into())) < 3_100);
        let uuid = |n: u64| {
            let hash = crate::col::fuse::splitmix64(n);
            let (high, mid, low) = (n >> 32, n >> 16 & 0xffff, n & 0xffff);
            let (node, rest) = (hash >> 48, hash & 0xffff_ffff_ffff);
            format!("{high:08x}-{mid:04x}-{low:04x}-{node:04x}-{rest:012x}")
        };
        assert!(round_trip(&many(uuid)) < 3_000 * 17);
        round_trip(&many(|n| match n % 7 {
            0 => format!("user {} logged in from 10.0.{}.{}", n % 99, n % 256, n % 13),
            1 => format!("took {:.6}s [{}]", n as f64 / 1e19, n % 5),
            2 => "nothing here".into(),
            3 => format!("only{n}"),
            4 => format!("{n}"),
            5 => format!("a\u{0}b{n}"),
            _ => format!("{:?}", vec![n % 10; (n % 60) as usize]),
        }));
        round_trip(&many(|n| {
            format!("t{} place {} of {}", n % 400, n % 8, n % 1_000)
        }));
    }

    /// Damage that a checksum missed gives an error or other texts, within
    /// the memory budget and without a panic.
    #[test]
    fn damaged_texts_do_not_panic() {
        let all = many(|n| format!("job {} of {:08x} in {}ms", n % 50, n as u32, n % 977));
        let slices: Vec<&[u8]> = all[..300].iter().map(Vec::as_slice).collect();
        let mut out = Sink::default();
        texts(&mut out, &slices);
        let streams = out.into_streams();
        for stream in 0..streams.len() {
            for at in 0..streams[stream].len().min(400) {
                for change in [1, 0x80, 0xff] {
                    let mut streams = streams.clone();
                    streams[stream][at] ^= change;
                    let mut input = Source::new(&streams).unwrap();
                    let _ = read_texts(&mut input, slices.len());
                }
            }
        }
    }
}
