//! `BinaryFuse8` version 2: an immutable set of 64-bit keys with a false
//! positive rate near 1/256, at about nine bits for each key of a large set.
//!
//! The wire format and every formula here are fixed. A reader that finds
//! another version, or a geometry that the formulas could leave, must treat
//! the filter as left out: it then excludes nothing.

pub(crate) const VERSION: u8 = 2;
/// Version, seed, three lengths and the number of fingerprints.
const HEAD: usize = 1 + 8 + 4 * 4;
/// The largest segment that a writer uses.
const MAX_SEGMENT: u32 = 1 << 18;
/// A key set that does not peel with one of so many seeds has no filter.
const MAX_SEEDS: u64 = 64;

/// What a key is. Keys of different domains never stand for each other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Domain {
    Trace = 0,
    Span = 1,
    Trigram = 2,
    Word = 3,
    Pair = 4,
    Code = 5,
}

fn mix(a: u64, b: u64) -> u64 {
    let product = u128::from(a) * u128::from(b);
    product as u64 ^ (product >> 64) as u64
}

/// The hash of every key. Segments have its values, so it can never change.
/// Whoever knows it can make different texts of the same key, which a filter
/// allows: it then has one more key than it would need. Nothing else may take
/// texts of the same key for equal.
pub(crate) fn hash(seed: u64, bytes: &[u8]) -> u64 {
    const P: [u64; 3] = [
        0xa076_1d64_78bd_642f,
        0xe703_7ed1_a0b4_28db,
        0x8ebc_6af0_9c88_c6e3,
    ];
    let long = |part: &[u8]| u64::from_le_bytes(part[..8].try_into().unwrap());
    let half = |part: &[u8]| u64::from(u32::from_le_bytes(part[..4].try_into().unwrap()));
    let n = bytes.len();
    let mut state = seed ^ P[0];
    let mut rest = bytes;
    while rest.len() > 16 {
        state = mix(long(rest) ^ P[1], long(&rest[8..]) ^ state);
        rest = &rest[16..];
    }
    let (a, b) = match n {
        16.. => (long(&bytes[n - 16..]), long(&bytes[n - 8..])),
        8.. => (long(bytes), long(&bytes[n - 8..])),
        4.. => (half(bytes), half(&bytes[n - 4..])),
        1.. => {
            let [first, middle, last] = [0, n / 2, n - 1].map(|at| u64::from(bytes[at]));
            (first << 16 | middle << 8 | last, 0)
        }
        0 => (0, 0),
    };
    mix(P[1] ^ n as u64, mix(a ^ P[1], b ^ state) ^ P[2])
}

/// The key of an id, a code, a word or a part of one.
pub(crate) fn key(domain: Domain, bytes: &[u8]) -> u64 {
    hash(domain as u64, bytes)
}

/// What the keys of the values of `path` start with.
pub(crate) fn path(path: &str) -> u64 {
    key(Domain::Pair, path.as_bytes())
}

/// The key of a path and one of its values.
pub(crate) fn pair(name: &str, value: &[u8]) -> u64 {
    hash(path(name), value)
}

/// The key of a three-character part.
pub(crate) fn trigram(part: usize) -> u64 {
    key(Domain::Trigram, &super::token::trigram_text(part))
}

pub(crate) fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Shape {
    seed: u64,
    segment: u32,
    segments: u32,
    /// `segment * segments`.
    starts: u32,
}

impl Shape {
    /// For `count` distinct keys.
    fn of(count: usize) -> Option<Self> {
        let count = u32::try_from(count).ok()?;
        let segment = if count < 2 {
            4
        } else {
            let exponent = (f64::from(count).ln() / 3.33_f64.ln() + 2.25).floor();
            (1_u32 << exponent as u32).min(MAX_SEGMENT)
        };
        let factor = if count < 2 {
            0.0
        } else {
            (0.875 + 0.25 * 1_000_000_f64.ln() / f64::from(count).ln()).max(1.125)
        };
        let capacity = (f64::from(count) * factor).round() as u32;
        let segments = capacity.div_ceil(segment).saturating_sub(2).max(1);
        Some(Self {
            seed: 0,
            segment,
            segments,
            starts: segment.checked_mul(segments)?,
        })
    }

    fn slots(self) -> Option<usize> {
        (self.segments.checked_add(2)?.checked_mul(self.segment)).map(|n| n as usize)
    }

    /// The fingerprint of a key, and the three slots that hold it.
    fn places(self, key: u64) -> (u8, [usize; 3]) {
        let h = splitmix64(key.wrapping_add(self.seed));
        let len = self.segment as usize;
        let mask = len - 1;
        let first = ((u128::from(h) * u128::from(self.starts)) >> 64) as usize;
        let second = (first + len) ^ ((h >> 16) as usize & mask);
        let third = (first + 2 * len) ^ ((h >> 32) as usize & mask);
        ((h ^ (h >> 32)) as u8, [first, second, third])
    }
}

/// The filter of `keys`, as it is stored. `None` when there is none.
pub(crate) fn build(keys: &mut Vec<u64>) -> Option<Vec<u8>> {
    keys.sort_unstable();
    keys.dedup();
    let mut shape = Shape::of(keys.len())?;
    let slots = shape.slots()?;
    (0..MAX_SEEDS).find_map(|attempt| {
        shape.seed = splitmix64(attempt);
        let prints = peel(shape, slots, keys)?;
        let mut out = Vec::with_capacity(HEAD + slots);
        out.push(VERSION);
        out.extend(shape.seed.to_le_bytes());
        for number in [shape.segment, shape.segments, shape.starts, slots as u32] {
            out.extend(number.to_le_bytes());
        }
        out.extend(prints);
        // A wrong filter would hide records, so nothing is taken on trust.
        let filter = Filter::parse(&out)?;
        keys.iter().all(|&key| filter.has(key)).then_some(out)
    })
}

/// Fingerprints such that those of the three slots of each key add up to the
/// fingerprint of that key.
fn peel(shape: Shape, slots: usize, keys: &[u64]) -> Option<Vec<u8>> {
    // How many keys each slot has left, and the sum of their positions.
    let mut left = vec![(0_u32, 0_u32); slots];
    for (number, &key) in keys.iter().enumerate() {
        for slot in shape.places(key).1 {
            left[slot].0 += 1;
            left[slot].1 ^= number as u32;
        }
    }
    let mut alone: Vec<u32> = (0..slots as u32)
        .filter(|&slot| left[slot as usize].0 == 1)
        .collect();
    let mut order = Vec::with_capacity(keys.len());
    while let Some(slot) = alone.pop() {
        let (count, number) = left[slot as usize];
        if count != 1 {
            continue;
        }
        order.push((slot, number));
        for other in shape.places(keys[number as usize]).1 {
            left[other].0 -= 1;
            left[other].1 ^= number;
            if left[other].0 == 1 {
                alone.push(other as u32);
            }
        }
    }
    if order.len() != keys.len() {
        return None;
    }
    let mut prints = vec![0_u8; slots];
    for (slot, number) in order.into_iter().rev() {
        let (print, places) = shape.places(keys[number as usize]);
        // The slot itself is still zero.
        prints[slot as usize] = places.iter().fold(print, |sum, &at| sum ^ prints[at]);
    }
    Some(prints)
}

/// A stored filter whose geometry was checked: no key leaves its slots.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Filter<'a> {
    shape: Shape,
    prints: &'a [u8],
}

impl<'a> Filter<'a> {
    pub(crate) fn parse(bytes: &'a [u8]) -> Option<Self> {
        let (head, prints) = bytes.split_at_checked(HEAD)?;
        let number = |at: usize| u32::from_le_bytes(head[at..at + 4].try_into().unwrap());
        let shape = Shape {
            seed: u64::from_le_bytes(head[1..9].try_into().unwrap()),
            segment: number(9),
            segments: number(13),
            starts: number(17),
        };
        (head[0] == VERSION
            && shape.segment.is_power_of_two()
            && shape.segment <= MAX_SEGMENT
            && shape.segments > 0
            && shape.segment.checked_mul(shape.segments) == Some(shape.starts)
            && shape.slots() == Some(prints.len())
            && number(21) as usize == prints.len())
        .then_some(Self { shape, prints })
    }

    /// `false` only when `key` is not in the set.
    pub(crate) fn has(&self, key: u64) -> bool {
        let (print, places) = self.shape.places(key);
        places.iter().fold(0, |sum, &at| sum ^ self.prints[at]) == print
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    fn keys(count: u64) -> Vec<u64> {
        (0..count)
            .map(|n| key(Domain::Trace, &n.to_le_bytes()))
            .collect()
    }

    #[test]
    fn every_key_is_found_and_few_others_are() {
        for count in [0, 1, 2, 3, 4, 5, 7, 10, 33, 100, 1_000, 5_000, 70_000] {
            let mut set = keys(count);
            set.extend(set.clone());
            let bytes = build(&mut set).expect("peels");
            let filter = Filter::parse(&bytes).unwrap();
            assert!(
                keys(count).into_iter().all(|key| filter.has(key)),
                "{count}"
            );
            let wrong = (0..20_000_u64)
                .filter(|n| filter.has(key(Domain::Span, &n.to_le_bytes())))
                .count();
            assert!(wrong < 200, "{count}: {wrong}");
            if count >= 5_000 {
                assert!(
                    bytes.len() as u64 * 8 < count * 11,
                    "{count}: {}",
                    bytes.len()
                );
            }
        }
    }

    /// Other implementations, and later versions of this one, must agree.
    #[test]
    fn golden_vectors() {
        assert_eq!(key(Domain::Trace, b"abc"), GOLDEN_KEYS[0]);
        assert_eq!(key(Domain::Code, b"abc"), GOLDEN_KEYS[1]);
        assert_eq!(pair("a.b", b"c"), GOLDEN_KEYS[2]);
        assert_eq!(
            trigram(crate::col::token::trigram_of(*b"a1Z").unwrap()),
            key(Domain::Trigram, b"a1z")
        );
        let text: Vec<u8> = (0..40).map(|i| (i * 37 + 11) as u8).collect();
        for (len, wanted) in GOLDEN_WORDS {
            assert_eq!(key(Domain::Word, &text[..len]), wanted, "{len}");
        }
        let mut all = Sha256::new();
        for domain in [
            Domain::Trace,
            Domain::Span,
            Domain::Trigram,
            Domain::Word,
            Domain::Pair,
            Domain::Code,
        ] {
            for len in 0..=text.len() {
                all.update(key(domain, &text[..len]).to_le_bytes());
            }
        }
        assert_eq!(crate::hex(&all.finalize()), GOLDEN_LENGTHS);
        let mut set: Vec<u64> = GOLDEN_KEYS.to_vec();
        assert_eq!(crate::hex(&build(&mut set).unwrap()), GOLDEN_FILTER);
        let seeded = Shape {
            seed: 0x0123_4567_89ab_cdef,
            segment: 64,
            segments: 5,
            starts: 320,
        };
        assert_eq!(seeded.places(GOLDEN_KEYS[0]), GOLDEN_PLACES);
    }

    #[test]
    fn damaged_filters_are_left_out_or_stay_in_bounds() {
        let bytes = build(&mut keys(100)).unwrap();
        for len in 0..bytes.len() {
            assert!(Filter::parse(&bytes[..len]).is_none());
        }
        for at in 0..HEAD {
            for bit in 0..8 {
                let mut bytes = bytes.clone();
                bytes[at] ^= 1 << bit;
                if let Some(filter) = Filter::parse(&bytes) {
                    for key in keys(1_000) {
                        filter.has(key);
                    }
                }
            }
        }
    }

    const GOLDEN_KEYS: [u64; 3] = [
        0x7bb6_a702_1234_103b,
        0x1278_3a4c_aff4_bf1f,
        0x51b5_41f6_9b94_d9a4,
    ];
    /// Keys of the start of a text.
    const GOLDEN_WORDS: [(usize, u64); 9] = [
        (0, 0xcd7b_98ef_cb6e_5876),
        (3, 0x22c2_c960_9122_8283),
        (4, 0x31d7_c6a1_f2df_8363),
        (8, 0x77c0_063d_5948_fd62),
        (16, 0x398e_792c_33f4_9fa6),
        (17, 0x6360_4d57_822d_b8b8),
        (32, 0x9e26_2c53_7324_16f6),
        (33, 0xed74_f5b5_308b_2987),
        (40, 0x0ffe_071f_791c_6a1d),
    ];
    /// The digest of those of every domain and every length up to 40.
    const GOLDEN_LENGTHS: &str = "430d64fe58174025be725336d7acd0335ea5b5a1f40ce51ec7eed946542a5f6a";
    const GOLDEN_FILTER: &str = "02afcd1d7b39a820e208000000010000000800000018000000000000000000000000000000007d000000000000003e0019";
    const GOLDEN_PLACES: (u8, [usize; 3]) = (254, [223, 291, 347]);
}
