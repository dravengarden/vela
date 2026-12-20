//! Histograms as bytes, of which each stands on its own.
use super::{V, get, invalid, io, put, unzig, zig};
use vela_core::{Buckets, ExpHistogram, ExplicitHistogram, raw::Kind};

fn byte(b: &mut &[u8]) -> io::Result<u8> {
    let (&v, rest) = b.split_first().ok_or_else(invalid)?;
    *b = rest;
    Ok(v)
}
fn float(b: &mut &[u8]) -> io::Result<f64> {
    let (v, rest) = b.split_first_chunk().ok_or_else(invalid)?;
    *b = rest;
    Ok(f64::from_le_bytes(*v))
}
fn optional(b: &mut &[u8]) -> io::Result<Option<f64>> {
    match byte(b)? {
        0 => Ok(None),
        1 => Ok(Some(float(b)?)),
        _ => Err(invalid()),
    }
}
fn signed(b: &mut &[u8]) -> io::Result<i32> {
    i32::try_from(unzig(get(b)?)).map_err(|_| invalid())
}
fn list<T>(
    b: &mut &[u8],
    limit: usize,
    read: fn(&mut &[u8]) -> io::Result<T>,
) -> io::Result<Vec<T>> {
    let n = get(b)?;
    if n > limit as u64 || n > b.len() as u64 {
        return Err(invalid());
    }
    // Not more than the limit.
    let mut all = Vec::with_capacity(n as usize);
    for _ in 0..n {
        all.push(read(b)?);
    }
    Ok(all)
}
fn buckets(b: &mut &[u8]) -> io::Result<Buckets> {
    Ok(Buckets {
        offset: signed(b)?,
        bucket_counts: list(b, vela_core::MAX_EXPONENTIAL_HISTOGRAM_BUCKETS * 2, get)?,
    })
}
pub(in crate::raw) fn histogram(b: &mut &[u8], kind: Kind) -> io::Result<V> {
    Ok(match kind {
        Kind::Explicit(_) => V::Explicit(Box::new(ExplicitHistogram {
            count: get(b)?,
            sum: optional(b)?,
            min: optional(b)?,
            max: optional(b)?,
            bounds: list(b, vela_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS, float)?,
            bucket_counts: list(b, vela_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS + 1, get)?,
        })),
        Kind::Exponential(_) => V::Exponential(Box::new(ExpHistogram {
            scale: signed(b)?,
            count: get(b)?,
            sum: float(b)?,
            min: float(b)?,
            max: float(b)?,
            zero_count: get(b)?,
            zero_threshold: float(b)?,
            positive: buckets(b)?,
            negative: buckets(b)?,
        })),
        _ => return Err(invalid()),
    })
}
fn counts(v: &[u64], out: &mut Vec<u8>) {
    put(v.len() as u64, out);
    for &n in v {
        put(n, out);
    }
}
pub(in crate::raw) fn distribution(h: &V, out: &mut Vec<u8>) {
    match h {
        V::Explicit(x) => {
            put(x.count, out);
            for f in [x.sum, x.min, x.max] {
                out.push(u8::from(f.is_some()));
                if let Some(n) = f {
                    out.extend(n.to_le_bytes());
                }
            }
            put(x.bounds.len() as u64, out);
            for f in &x.bounds {
                out.extend(f.to_le_bytes());
            }
            counts(&x.bucket_counts, out);
        }
        V::Exponential(x) => {
            put(zig(x.scale.into()), out);
            put(x.count, out);
            for f in [x.sum, x.min, x.max] {
                out.extend(f.to_le_bytes());
            }
            put(x.zero_count, out);
            out.extend(x.zero_threshold.to_le_bytes());
            for side in [&x.positive, &x.negative] {
                put(zig(side.offset.into()), out);
                counts(&side.bucket_counts, out);
            }
        }
        _ => unreachable!(),
    }
}
