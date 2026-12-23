//! `histogram_quantile(q, hist)`: a quantile of what the columns `..._hist` of a group
//! have. The answer says between which bounds the exact one is.

use super::columns::hist_fields;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Float64Type, Int64Type};
use datafusion::common::{Result, exec_err};
use datafusion::logical_expr::Accumulator;
use datafusion::scalar::ScalarValue;
use serde_json::json;
use std::collections::BTreeMap;
use std::mem::size_of;

/// The numbers of a group.
#[derive(Debug)]
pub(crate) struct Quantile {
    q: f64,
    sum: f64,
    min: f64,
    max: f64,
    /// How many numbers there are above the second bound and not above the first,
    /// by the bits of the bounds in an order as that of the numbers.
    buckets: BTreeMap<(u64, u64), u64>,
}

/// Bits that compare as the numbers do.
fn bits(x: f64) -> u64 {
    // Without the difference between the two zeros.
    let bits = (x + 0.0).to_bits();
    if bits >> 63 == 0 {
        bits | 1 << 63
    } else {
        !bits
    }
}
fn number(bits: u64) -> f64 {
    f64::from_bits(if bits >> 63 == 1 {
        bits & !(1 << 63)
    } else {
        !bits
    })
}

/// A number and the bounds of the exact one.
#[derive(Clone, Copy)]
struct Estimate {
    value: f64,
    lo: f64,
    hi: f64,
}

impl Quantile {
    pub(crate) fn new(q: f64) -> Self {
        Self {
            q,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            buckets: BTreeMap::new(),
        }
    }

    /// The types of the arguments, if they are those of this function.
    pub(crate) fn takes(given: &[DataType]) -> Option<Vec<DataType>> {
        let hist = DataType::Struct(hist_fields());
        let [q, column] = given else { return None };
        (q.is_numeric() && *column == hist).then(|| vec![DataType::Float64, hist])
    }

    fn add(&mut self, bucket: (u64, u64), n: u64) {
        let known = self.buckets.entry(bucket).or_default();
        *known = known.saturating_add(n);
    }

    /// The number with this rank, from 0.
    fn at(&self, rank: u64, count: u64) -> Estimate {
        let exactly = |value| Estimate {
            value,
            lo: value,
            hi: value,
        };
        if rank == 0 {
            return exactly(self.min);
        }
        if rank + 1 >= count {
            return exactly(self.max);
        }
        let mut before = 0;
        for (&(upto, above), &n) in &self.buckets {
            if rank < before + n {
                let lo = number(above).max(self.min);
                let hi = number(upto).min(self.max);
                // As if they were at the same distance from each other.
                let part = ((rank - before) as f64 + 0.5) / n as f64;
                let value = (lo + (hi - lo) * part).clamp(lo, hi);
                return Estimate { value, lo, hi };
            }
            before += n;
        }
        exactly(self.max)
    }

    fn answer(&self) -> Result<String> {
        let count: u64 = self.buckets.values().sum();
        if count == 0 {
            let empty = json!({"value": null, "lo": null, "hi": null, "count": 0, "sum": null,
                "notes": ["empty_histogram: there are no numbers"]});
            return Ok(empty.to_string());
        }
        let mut last = u64::MIN;
        for &(upto, above) in self.buckets.keys() {
            if above < last {
                return exec_err!(
                    "histogram_quantile: one group has distributions with different bounds; ask one measure of one view at a time"
                );
            }
            last = upto;
        }
        // As percentile_cont has it.
        let rank = self.q * (count - 1) as f64;
        let below = self.at(rank.floor() as u64, count);
        let next = self.at(rank.ceil() as u64, count);
        let value = below.value + (next.value - below.value) * rank.fract();
        Ok(
            json!({"value": value, "lo": below.lo, "hi": next.hi, "count": count,
            "sum": self.sum})
            .to_string(),
        )
    }
}

impl Accumulator for Quantile {
    fn update_batch(&mut self, columns: &[ArrayRef]) -> Result<()> {
        let hist = columns[1].as_struct();
        let numbers = |i: usize| hist.column(i).as_primitive::<Float64Type>();
        let (sums, mins, maxs) = (numbers(0), numbers(1), numbers(2));
        let lists = hist.column(3).as_list::<i32>();
        let buckets = lists.values().as_struct();
        let above = buckets.column(0).as_primitive::<Float64Type>();
        let upto = buckets.column(1).as_primitive::<Float64Type>();
        let counts = buckets.column(2).as_primitive::<Int64Type>();
        let or = |of: &datafusion::arrow::array::Float64Array, i, none| {
            bits(if of.is_valid(i) { of.value(i) } else { none })
        };
        for row in 0..hist.len() {
            if hist.is_null(row) {
                continue;
            }
            self.sum += sums.value(row);
            self.min = self.min.min(mins.value(row));
            self.max = self.max.max(maxs.value(row));
            let offsets = lists.value_offsets();
            for i in offsets[row] as usize..offsets[row + 1] as usize {
                let bucket = (or(upto, i, f64::INFINITY), or(above, i, f64::NEG_INFINITY));
                self.add(bucket, u64::try_from(counts.value(i)).unwrap_or(0));
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::from(self.answer()?))
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.buckets.len() * 2 * size_of::<((u64, u64), u64)>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut out = Vec::with_capacity(24 * (1 + self.buckets.len()));
        for number in [self.sum, self.min, self.max] {
            out.extend(number.to_bits().to_le_bytes());
        }
        for (&(upto, above), &n) in &self.buckets {
            for number in [upto, above, n] {
                out.extend(number.to_le_bytes());
            }
        }
        Ok(vec![ScalarValue::Binary(Some(out))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let states: &BinaryArray = states[0].as_binary();
        for state in states.iter().flatten() {
            let mut numbers = state.chunks_exact(8).map(|bytes| {
                let mut number = [0; 8];
                number.copy_from_slice(bytes);
                u64::from_le_bytes(number)
            });
            let mut next = || numbers.next();
            let (Some(sum), Some(min), Some(max)) = (next(), next(), next()) else {
                return exec_err!("a damaged state of histogram_quantile");
            };
            self.sum += f64::from_bits(sum);
            self.min = self.min.min(f64::from_bits(min));
            self.max = self.max.max(f64::from_bits(max));
            while let (Some(upto), Some(above), Some(n)) = (next(), next(), next()) {
                self.add((upto, above), n);
            }
        }
        Ok(())
    }
}
