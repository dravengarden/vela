//! Each chunk has one identity, numeric type and histogram schema. Integers
//! use modular arithmetic so even transitions between signed extremes invert.
pub(super) mod binary;
pub(super) mod clb4;
use super::{BTreeSet, Hash, Record, Sample, hash, invalid, io};
use vela_core::raw::{SampleValue as V, Series};

pub(super) fn put(mut n: u64, out: &mut Vec<u8>) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}
#[inline]
pub(super) fn get(bytes: &mut &[u8]) -> io::Result<u64> {
    if let [b @ 0..128, rest @ ..] = *bytes {
        *bytes = rest;
        return Ok(u64::from(*b));
    }
    // Batch slot jumps and dictionary lengths usually take two bytes.
    // The second byte must terminate the number and be nonzero.
    if let [lo, hi @ 1..128, rest @ ..] = *bytes {
        *bytes = rest;
        return Ok(u64::from(*lo & 127) | (u64::from(*hi) << 7));
    }
    get_long(bytes)
}
fn get_long(bytes: &mut &[u8]) -> io::Result<u64> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let (&b, rest) = bytes.split_first().ok_or_else(invalid)?;
        *bytes = rest;
        if shift == 63 && b > 1 {
            return Err(invalid());
        }
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            if shift != 0 && b == 0 {
                return Err(invalid());
            }
            return Ok(n);
        }
    }
    Err(invalid())
}
pub(super) fn zig(x: i64) -> u64 {
    ((x << 1) ^ (x >> 63)).cast_unsigned()
}
pub(super) fn unzig(x: u64) -> i64 {
    (x >> 1).cast_signed() ^ -(x & 1).cast_signed()
}

pub(super) fn compatible(a: &V, b: &V) -> bool {
    match (a, b) {
        (V::Explicit(x), V::Explicit(y)) => x
            .bounds
            .iter()
            .map(|v| v.to_bits())
            .eq(y.bounds.iter().map(|v| v.to_bits())),
        (V::Exponential(x), V::Exponential(y)) => {
            x.scale == y.scale && x.zero_threshold.to_bits() == y.zero_threshold.to_bits()
        }
        _ => std::mem::discriminant(a) == std::mem::discriminant(b),
    }
}
pub(super) fn labels(s: &Series) -> io::Result<BTreeSet<Hash>> {
    let mut labels = BTreeSet::new();
    for (ns, map) in [
        ("resource", s.resource.as_ref()),
        ("scope", &s.scope_labels),
        ("point", &s.labels),
    ] {
        for pair in map {
            labels.insert(hash(&serde_json::to_vec(&(ns, pair))?));
        }
    }
    for (name, value) in [
        ("service", s.service.as_ref()),
        ("name", &s.name),
        ("unit", &s.unit),
        ("scope", &s.scope),
        ("version", &s.scope_version),
        ("scope_schema", &s.scope_schema),
        ("resource_schema", &s.resource_schema),
    ] {
        if !value.is_empty() {
            labels.insert(hash(&serde_json::to_vec(&(name, value))?));
        }
    }
    Ok(labels)
}
