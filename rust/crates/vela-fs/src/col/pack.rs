//! Numbers of one column. Every length and count is checked against what is
//! left of the input before anything is allocated for it.

use super::damaged;
use std::io;

pub(crate) fn put(out: &mut Vec<u8>, mut number: u64) {
    while number >= 128 {
        out.push(number as u8 | 128);
        number >>= 7;
    }
    out.push(number as u8);
}

pub(crate) const fn zigzag(number: i64) -> u64 {
    ((number << 1) ^ (number >> 63)) as u64
}
pub(crate) const fn unzigzag(number: u64) -> i64 {
    (number >> 1).cast_signed() ^ -(number & 1).cast_signed()
}

/// The streams of an encoded column: small ones share the first, so that only
/// streams that are worth it are compressed on their own.
#[derive(Default)]
pub(crate) struct Sink {
    pub(crate) main: Vec<u8>,
    pub(crate) parts: Vec<Vec<u8>>,
}

/// A stream of at least this size is stored on its own.
const OWN_STREAM: usize = 768;

impl Sink {
    pub(crate) fn byte(&mut self, byte: u8) {
        self.main.push(byte);
    }
    pub(crate) fn number(&mut self, number: u64) {
        put(&mut self.main, number);
    }
    pub(crate) fn blob(&mut self, bytes: Vec<u8>) {
        if bytes.len() >= OWN_STREAM {
            self.byte(1);
            self.parts.push(bytes);
        } else {
            self.byte(0);
            self.number(bytes.len() as u64);
            self.main.extend(bytes);
        }
    }
    pub(crate) fn into_streams(self) -> Vec<Vec<u8>> {
        let mut streams = vec![self.main];
        streams.extend(self.parts);
        streams
    }
}

/// Reads what a [`Sink`] wrote.
pub(crate) struct Source<'a> {
    main: &'a [u8],
    parts: std::slice::Iter<'a, Vec<u8>>,
    /// Bytes that decoding may still allocate.
    budget: usize,
}

impl<'a> Source<'a> {
    pub(crate) fn new(streams: &'a [Vec<u8>]) -> io::Result<Self> {
        let (main, parts) = streams.split_first().ok_or_else(damaged)?;
        Ok(Self {
            main,
            parts: parts.iter(),
            budget: super::MAX_DECODED * 4,
        })
    }
    /// Account for memory before it is allocated.
    pub(crate) fn charge(&mut self, bytes: usize) -> io::Result<()> {
        self.budget = self.budget.checked_sub(bytes).ok_or_else(damaged)?;
        Ok(())
    }
    pub(crate) fn bytes(&mut self, len: usize) -> io::Result<&'a [u8]> {
        let (bytes, rest) = self.main.split_at_checked(len).ok_or_else(damaged)?;
        self.main = rest;
        Ok(bytes)
    }
    /// Whether the following number stream has untransformed short codes.
    pub(super) fn has_small_planes(&self) -> bool {
        matches!(self.main, [PLANES, 0, 1..=16, ..])
    }
    /// Untransformed codes starting at zero. Eight consecutive codes
    /// occupy exactly width bytes, with no inter-group bit offset.
    pub(super) fn packed_codes(&mut self, count: usize) -> io::Result<Option<Vec<u32>>> {
        let [0, 0, width @ 1..=8, ..] = self.main else {
            return Ok(None);
        };
        let width = usize::from(*width);
        self.bytes(3)?;
        self.charge(count.checked_mul(8).ok_or_else(damaged)?)?;
        let bytes = self.blob()?;
        if bytes.len() != (count * width).div_ceil(8) {
            return Err(damaged());
        }
        let mask = (1_u64 << width) - 1;
        let mut codes = Vec::with_capacity(count);
        let mut rest = bytes;
        while codes.len() + 8 <= count && rest.len() >= 8 {
            let word = u64::from_le_bytes(*rest.first_chunk().unwrap());
            codes.extend((0..8).map(|i| ((word >> (i * width)) & mask) as u32));
            rest = &rest[width..];
        }
        for i in codes.len()..count {
            let bit = i * width;
            let mut pair = [bytes[bit / 8], 0];
            if bit % 8 + width > 8 {
                pair[1] = bytes[bit / 8 + 1];
            }
            codes.push((u64::from(u16::from_le_bytes(pair)) >> (bit % 8) & mask) as u32);
        }
        Ok(Some(codes))
    }
    pub(super) fn peek(&self) -> io::Result<u8> {
        self.main.first().copied().ok_or_else(damaged)
    }
    pub(crate) fn byte(&mut self) -> io::Result<u8> {
        Ok(self.bytes(1)?[0])
    }
    /// The shortest encoding of a number, and no other.
    pub(crate) fn number(&mut self) -> io::Result<u64> {
        let mut number = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            if (shift == 63 && byte > 1) || (shift > 0 && byte == 0) {
                return Err(damaged());
            }
            number |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(number);
            }
        }
        Err(damaged())
    }
    /// A number of things that each take at least one byte.
    pub(crate) fn count(&mut self) -> io::Result<usize> {
        let count = self.number()?;
        if count > self.main.len() as u64 {
            return Err(damaged());
        }
        Ok(count as usize)
    }
    pub(crate) fn blob(&mut self) -> io::Result<&'a [u8]> {
        match self.byte()? {
            0 => {
                let len = usize::try_from(self.number()?).map_err(|_| damaged())?;
                self.bytes(len)
            }
            1 => self.parts.next().map(Vec::as_slice).ok_or_else(damaged),
            _ => Err(damaged()),
        }
    }
    /// Whether nothing is left.
    pub(crate) fn finish(mut self) -> io::Result<()> {
        if self.main.is_empty() && self.parts.next().is_none() {
            Ok(())
        } else {
            Err(damaged())
        }
    }
}

// Each number less the one before it, or less that of the base column.
const DELTA: u8 = 1;
const BASED: u8 = 2;
/// Bytes of equal weight together instead of `width` bits for each number.
const PLANES: u8 = 4;

/// An estimate of the bits that an entropy coder needs for `bytes`.
fn entropy_bits(bytes: impl Iterator<Item = u8>) -> f64 {
    let mut counts = [0_u32; 256];
    let mut total = 0_u32;
    for byte in bytes {
        counts[usize::from(byte)] += 1;
        total += 1;
    }
    let all = f64::from(total);
    let bits: f64 = counts
        .iter()
        .filter(|&&n| n > 0)
        .map(|&n| f64::from(n) * (all / f64::from(n)).log2())
        .sum();
    // The table of symbols.
    bits + counts.iter().filter(|&&n| n > 0).count() as f64 * 4.0
}

struct Trial {
    flags: u8,
    least: u64,
    width: u32,
    cost: f64,
    numbers: Vec<u64>,
}

impl Trial {
    fn new(flags: u8, numbers: Vec<u64>) -> Self {
        let least = numbers.iter().copied().min().unwrap_or(0);
        let most = numbers.iter().copied().max().unwrap_or(0);
        let width = 64 - (most - least).leading_zeros();
        let packed = f64::from(width) * numbers.len() as f64;
        let planes: f64 = (0..width.div_ceil(8))
            .map(|plane| entropy_bits(numbers.iter().map(|n| ((n - least) >> (8 * plane)) as u8)))
            .sum();
        let (flags, cost) = if width > 0 && planes < packed * 0.98 {
            (flags | PLANES, planes)
        } else {
            (flags, packed)
        };
        Self {
            flags,
            least,
            width,
            cost,
            numbers,
        }
    }
}

/// Store `numbers`. The reader has to know how many there are, and `base`.
pub(crate) fn numbers(out: &mut Sink, numbers: &[u64], base: Option<&[u64]>) {
    let mut best = Trial::new(0, numbers.to_vec());
    // No transform can improve on a constant.
    if best.width == 0 {
        out.byte(0);
        out.number(best.least);
        out.byte(0);
        return;
    }
    let mut offer = |trial: Trial| {
        if trial.cost < best.cost {
            best = trial;
        }
    };
    if numbers.len() > 1 {
        let mut last = 0_u64;
        let mut deltas: Vec<u64> = numbers
            .iter()
            .map(|&n| {
                zigzag(
                    n.wrapping_sub(std::mem::replace(&mut last, n))
                        .cast_signed(),
                )
            })
            .collect();
        // The first one is stored apart, as it would widen all others.
        deltas[0] = deltas[1];
        offer(Trial::new(DELTA, deltas));
    }
    if let Some(base) = base {
        let less = |(&n, &b): (&u64, &u64)| zigzag(n.wrapping_sub(b).cast_signed());
        offer(Trial::new(
            BASED,
            numbers.iter().zip(base).map(less).collect(),
        ));
    }
    out.byte(best.flags);
    if best.flags & DELTA != 0 {
        out.number(numbers[0]);
    }
    out.number(best.least);
    out.byte(best.width as u8);
    if best.width > 0 {
        let all = best.numbers.iter().map(|n| n - best.least);
        if best.flags & PLANES == 0 {
            out.blob(pack_bits(all, numbers.len(), best.width));
        } else {
            for plane in 0..best.width.div_ceil(8) {
                out.blob(all.clone().map(|n| (n >> (8 * plane)) as u8).collect());
            }
        }
    }
}

fn pack_bits(numbers: impl Iterator<Item = u64>, count: usize, width: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity((count * width as usize).div_ceil(8) + 8);
    let (mut bits, mut used) = (0_u128, 0);
    for number in numbers {
        bits |= u128::from(number) << used;
        used += width;
        while used >= 8 {
            out.push(bits as u8);
            bits >>= 8;
            used -= 8;
        }
    }
    if used > 0 {
        out.push(bits as u8);
    }
    out
}

/// Borrow one or two byte planes with no transform or offset. A caller
/// that gets None must restart with the ordinary decoder.
pub(super) fn small_planes<'a>(
    input: &mut Source<'a>,
    count: usize,
) -> io::Result<Option<(&'a [u8], &'a [u8])>> {
    if input.byte()? != PLANES || input.number()? != 0 {
        return Ok(None);
    }
    let width = input.byte()?;
    if !(1..=16).contains(&width) {
        return Ok(None);
    }
    input.charge(count.checked_mul(8).ok_or_else(damaged)?)?;
    let low = input.blob()?;
    let high = if width > 8 { input.blob()? } else { &[] };
    if low.len() != count || (width > 8 && high.len() != count) {
        return Err(damaged());
    }
    Ok(Some((low, high)))
}

/// `count` numbers that [`numbers`] stored.
pub(crate) fn read_numbers(
    input: &mut Source<'_>,
    count: usize,
    base: Option<&[u64]>,
) -> io::Result<Vec<u64>> {
    read_prefix(input, count, base, count)
}

/// Delta coding needs every earlier value. Read and check every plane but
/// only combine the bytes up to the last row that can be observed.
pub(super) fn read_prefix(
    input: &mut Source<'_>,
    count: usize,
    base: Option<&[u64]>,
    end: usize,
) -> io::Result<Vec<u64>> {
    let flags = input.byte()?;
    let transform = flags & !PLANES;
    if transform > BASED || (transform == DELTA && count == 0) {
        return Err(damaged());
    }
    let first = if transform == DELTA {
        input.number()?
    } else {
        0
    };
    let least = input.number()?;
    let width = u32::from(input.byte()?);
    if width > 64 {
        return Err(damaged());
    }
    input.charge(count.checked_mul(8).ok_or_else(damaged)?)?;
    let mut all = if width == 0 {
        vec![least; count]
    } else if flags & PLANES == 0 {
        unpack_bits(input.blob()?, count, width, least)?
    } else if width <= 16 {
        // The short codes and gaps of sparse attributes usually have one
        // or two planes. Combine them and the offset in one pass.
        let low = input.blob()?;
        if low.len() != count {
            return Err(damaged());
        }
        let mut all = Vec::with_capacity(count);
        all.resize(end, 0_u64);
        if width <= 8 {
            for (slot, &n) in all.iter_mut().zip(low) {
                *slot = least.wrapping_add(u64::from(n));
            }
        } else {
            let high = input.blob()?;
            if high.len() != count {
                return Err(damaged());
            }
            for ((slot, &lo), &hi) in all.iter_mut().zip(low).zip(high) {
                *slot = least.wrapping_add(u64::from(u16::from_le_bytes([lo, hi])));
            }
        }
        all
    } else {
        let mut all = Vec::with_capacity(count);
        all.resize(end, 0_u64);
        for plane in 0..width.div_ceil(8) {
            let bytes = input.blob()?;
            if bytes.len() != count {
                return Err(damaged());
            }
            for (number, &byte) in all.iter_mut().zip(bytes) {
                *number |= u64::from(byte) << (8 * plane);
            }
        }
        for number in &mut all {
            *number = number.wrapping_add(least);
        }
        all
    };
    match transform {
        DELTA => {
            all[0] = first;
            for at in 1..all.len() {
                all[at] = all[at - 1].wrapping_add(unzigzag(all[at]) as u64);
            }
        }
        BASED => {
            let base = base.filter(|b| b.len() == count).ok_or_else(damaged)?;
            for (number, base) in all.iter_mut().zip(base) {
                *number = base.wrapping_add(unzigzag(*number) as u64);
            }
        }
        _ => {}
    }
    all.resize(count, 0);
    Ok(all)
}

fn unpack_bits(bytes: &[u8], count: usize, width: u32, least: u64) -> io::Result<Vec<u64>> {
    if bytes.len() != (count * width as usize).div_ceil(8) {
        return Err(damaged());
    }
    let mask = u64::MAX >> (64 - width);
    let mut all = Vec::with_capacity(count);
    // The numbers whose bits are in the 8 bytes from that of their first one, as
    // far as there are 8.
    let whole = match bytes.len().checked_sub(8) {
        Some(end) if width <= 57 => count.min((end * 8 + 7) / width as usize + 1),
        _ => 0,
    };
    all.extend((0..whole).map(|number| {
        let bit = number * width as usize;
        let word = bytes[bit / 8..].first_chunk().expect("8 bytes follow");
        (u64::from_le_bytes(*word) >> (bit % 8) & mask).wrapping_add(least)
    }));
    for number in whole..count {
        let bit = number * width as usize;
        let mut word = [0_u8; 16];
        let rest = &bytes[bit / 8..];
        let len = rest.len().min(16);
        word[..len].copy_from_slice(&rest[..len]);
        let value = (u128::from_le_bytes(word) >> (bit % 8)) as u64 & mask;
        all.push(value.wrapping_add(least));
    }
    Ok(all)
}

/// Yes or no for each row: nothing but the answer when it is the same for all.
pub(crate) fn bits(out: &mut Sink, bits: &[bool]) {
    if let Some(&first) = bits.first()
        && bits.iter().any(|&bit| bit != first)
    {
        out.byte(2);
        out.blob(pack_bits(
            bits.iter().map(|&bit| u64::from(bit)),
            bits.len(),
            1,
        ));
    } else {
        out.byte(u8::from(bits.first() == Some(&true)));
    }
}
pub(crate) fn read_bits(input: &mut Source<'_>, count: usize) -> io::Result<Vec<bool>> {
    input.charge(count)?;
    Ok(match input.byte()? {
        0 => vec![false; count],
        1 => vec![true; count],
        2 => {
            let bytes = input.blob()?;
            if bytes.len() != count.div_ceil(8) {
                return Err(damaged());
            }
            let mut bits = vec![false; count];
            let (whole, tail) = bits.as_chunks_mut::<8>();
            for (chunk, &byte) in whole.iter_mut().zip(bytes) {
                *chunk = std::array::from_fn(|bit| byte & (1 << bit) != 0);
            }
            for (bit, set) in tail.iter_mut().enumerate() {
                *set = bytes[whole.len()] & (1 << bit) != 0;
            }
            bits
        }
        _ => return Err(damaged()),
    })
}
/// Where the bits are set that [`bits`] stored.
pub(crate) fn read_set_bits(input: &mut Source<'_>, count: usize) -> io::Result<Vec<u32>> {
    Ok(match input.byte()? {
        0 => Vec::new(),
        1 => {
            input.charge(count * 4)?;
            (0..count as u32).collect()
        }
        2 => {
            let bytes = input.blob()?;
            if bytes.len() != count.div_ceil(8) {
                return Err(damaged());
            }
            let ones: u32 = bytes.iter().map(|byte| byte.count_ones()).sum();
            input.charge(ones as usize * 4)?;
            let mut all = Vec::with_capacity(ones as usize);
            for (bytes, start) in bytes.chunks(8).zip((0_u32..).step_by(64)) {
                let mut word = [0; 8];
                word[..bytes.len()].copy_from_slice(bytes);
                let mut word = u64::from_le_bytes(word);
                while word > 0 {
                    all.push(start + word.trailing_zeros());
                    word &= word - 1;
                }
            }
            // No bits follow the last one.
            if all.last().is_some_and(|&last| last as usize >= count) {
                return Err(damaged());
            }
            all
        }
        _ => return Err(damaged()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(all: &[u64], base: Option<&[u64]>) -> usize {
        let mut out = Sink::default();
        numbers(&mut out, all, base);
        let streams = out.into_streams();
        let mut input = Source::new(&streams).unwrap();
        assert_eq!(read_numbers(&mut input, all.len(), base).unwrap(), all);
        input.finish().unwrap();
        // Planes pay off only once they are compressed.
        let stored = |stream: &Vec<u8>| zstd::bulk::compress(stream, 3).unwrap().len();
        streams.iter().map(stored).sum()
    }

    #[test]
    fn a_numeric_prefix_still_checks_the_full_planes() {
        for transform in [0, DELTA, BASED] {
            for width in [8_u8, 16, 32, 64] {
                let mut out = Sink::default();
                out.byte(PLANES | transform);
                if transform == DELTA {
                    out.number(u64::MAX);
                }
                out.number(13);
                out.byte(width);
                for plane in 0..width / 8 {
                    out.blob((0..1024).map(|i| (i as u8).wrapping_add(plane)).collect());
                }
                let mut streams = out.into_streams();
                let base = [123_u64; 1024];
                let read = |streams: &[Vec<u8>], end| {
                    let mut input = Source::new(streams)?;
                    let values = read_prefix(&mut input, 1024, Some(&base), end)?;
                    input.finish()?;
                    io::Result::Ok(values)
                };
                let all = read(&streams, 1024).unwrap();
                for end in [1, 17, 999] {
                    assert_eq!(read(&streams, end).unwrap()[..end], all[..end]);
                }
                streams.last_mut().unwrap().pop();
                assert!(read(&streams, 1).is_err());
            }
        }
    }

    #[test]
    fn numbers_round_trip() {
        let mut state = 7_u64;
        let mut random = || {
            state = crate::col::fuse::splitmix64(state);
            state
        };
        for count in [0, 1, 2, 3, 7, 8, 9, 17, 100, 5_000] {
            for width in 0..=64 {
                let mask = u64::MAX.checked_shr(64 - width).unwrap_or(0);
                let all: Vec<u64> = (0..count).map(|_| random() & mask).collect();
                round_trip(&all, None);
                let near: Vec<u64> = all.iter().map(|n| n.wrapping_add(random() % 16)).collect();
                let size = round_trip(&near, Some(&all));
                assert!(count < 5_000 || size < count * 3 / 4, "{width}: {size}");
            }
        }
        round_trip(&[u64::MAX, 0, u64::MAX, 1 << 63], None);
        let steps: Vec<u64> = (0..5_000).map(|n| (1 << 60) + n * 1_000).collect();
        assert!(round_trip(&steps, None) < 32);
    }

    #[test]
    fn only_the_shortest_number_is_read() {
        for bytes in [&[0x80, 0][..], &[0xff; 10], &[0x80], &[]] {
            let streams = [bytes.to_vec()];
            assert!(Source::new(&streams).unwrap().number().is_err());
        }
        for number in [0, 127, 128, u64::MAX] {
            let mut bytes = Vec::new();
            put(&mut bytes, number);
            let streams = [bytes];
            assert_eq!(Source::new(&streams).unwrap().number().unwrap(), number);
        }
    }

    #[test]
    fn bits_round_trip() {
        for all in [
            vec![],
            vec![true; 9],
            vec![false; 9],
            vec![true, false, true],
            (0..200).map(|at| at % 63 == 1).collect(),
        ] {
            let mut out = Sink::default();
            bits(&mut out, &all);
            let streams = out.into_streams();
            let mut input = Source::new(&streams).unwrap();
            assert_eq!(read_bits(&mut input, all.len()).unwrap(), all);
            input.finish().unwrap();
            let mut input = Source::new(&streams).unwrap();
            let set = read_set_bits(&mut input, all.len()).unwrap();
            let wanted = (0..all.len() as u32).filter(|&at| all[at as usize]);
            assert_eq!(set, wanted.collect::<Vec<_>>());
            input.finish().unwrap();
        }
    }
}
