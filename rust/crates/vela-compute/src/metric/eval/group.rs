//! Windows of samples that a caller has grouped already, such as an aggregate of
//! SQL. They are evaluated as a range selector would: `sum(increase(..))`,
//! `sum(rate(..))` and `histogram_quantile(q, sum(increase(..)))` for cumulative
//! series, and the sum of the samples for delta series.
use super::observed::{Bounds, Observed, Samples, Window};
use super::ops::{Estimate, Rollup, seconds, statistic};
use super::{Histogram, INVALID};
use crate::metric::data::SeriesData;
use std::collections::BTreeMap;
use vela_core::raw::{Kind, Sample, SampleValue as V, Temporality};

const STALE: &str = "stale_boundary";

/// The change of one series over a window.
struct Change {
    increase: f64,
    rate: Option<f64>,
    resets: u64,
    histogram: Option<Histogram>,
    notes: [Option<&'static str>; 2],
}

/// `samples` are in order of time. The first is from before the window if there
/// is a `predecessor`.
fn change(samples: &[Sample], predecessor: bool) -> Estimate<Change> {
    let (Some(own), Some(last)) = (samples.get(usize::from(predecessor)), samples.last()) else {
        return Err("insufficient_observations");
    };
    let kind = own.series.kind;
    let cumulative = matches!(
        kind,
        Kind::Sum {
            temporality: Temporality::Cumulative,
            ..
        } | Kind::Explicit(Temporality::Cumulative)
            | Kind::Exponential(Temporality::Cumulative)
    );
    let distribution = matches!(kind, Kind::Explicit(_) | Kind::Exponential(_));
    let all = Observed::new(samples);
    let bounds = Bounds {
        from: 0,
        start: own.event_ns.saturating_sub(1),
        end: last.event_ns,
        instant: false,
        pre: cumulative,
    };
    let Some(Window { lo, hi, lost }) = all.window(bounds, &mut [0; 2]) else {
        return Err(STALE);
    };
    let window = Samples::Window(&all, lo, hi);
    if cumulative {
        let of = |op| window.rollup(op, &[], last.event_ns);
        let grown = of(Rollup::Increase)?;
        return Ok(Change {
            increase: grown.value,
            rate: if distribution {
                None
            } else {
                Some(of(Rollup::Rate)?.value)
            },
            resets: of(Rollup::Resets)?.value as u64,
            histogram: grown.histogram.map(|h| *h),
            notes: lost,
        });
    }
    let mut change = Change {
        increase: f64::NAN,
        rate: None,
        resets: 0,
        histogram: None,
        // A range selector without a predecessor does not say this.
        notes: [(lo > 0 && !all.stale.is_empty()).then_some(STALE), None],
    };
    if distribution {
        let mut each = samples[lo..hi].iter().map(|s| Histogram::raw(&s.value));
        let mut sum = each.next().flatten().ok_or(INVALID)?;
        for h in each {
            sum.add(&h.ok_or(INVALID)?, true)?;
        }
        change.histogram = Some(sum);
        return Ok(change);
    }
    change.increase = window
        .rollup(Rollup::Statistic("sum"), &[], last.event_ns)?
        .value;
    if !change.increase.is_finite() {
        return Err("non_finite_sample");
    }
    // The first sample counts from its start, and not from before the one before it.
    let before = lo.checked_sub(1).map(|i| &samples[i]);
    let before = before
        .filter(|s| !matches!(s.value, V::Stale))
        .map_or(0, |s| s.event_ns);
    let from = samples[lo].start_ns.max(before);
    if from > 0 && from < last.event_ns {
        change.rate = Some(change.increase / seconds(from, last.event_ns)?);
    }
    Ok(change)
}

/// The changes of several series over a window, added up.
#[derive(Default)]
pub struct Changes {
    /// The number of series that are in the answer.
    pub series: usize,
    pub resets: u64,
    /// What weakens the answer, and the number of series that it is about.
    pub notes: BTreeMap<&'static str, usize>,
    /// Why series are not in the answer, and their number.
    pub left_out: BTreeMap<&'static str, usize>,
    /// Whether exponential histograms were brought to a lower scale.
    pub rescaled: bool,
    scale: Option<i32>,
    increases: Vec<f64>,
    rates: Vec<f64>,
    histogram: Option<Histogram>,
    incompatible: bool,
}
impl Changes {
    /// Exponential histograms of a higher scale than `scale` are brought to it.
    /// Its buckets are the unions of theirs, so that all have the same.
    #[must_use]
    pub fn new(scale: Option<i32>) -> Self {
        Self {
            scale,
            ..Self::default()
        }
    }
    /// Add one series: its samples in the order they were stored, all of one kind,
    /// after the last one before the window if there is a `predecessor`.
    pub fn add(&mut self, mut samples: Vec<Sample>, predecessor: bool) {
        for sample in &mut samples {
            if let (V::Exponential(h), Some(scale)) = (&mut sample.value, self.scale)
                && let by @ 1.. = h.scale.saturating_sub(scale)
            {
                h.downscale(by.cast_unsigned());
                self.rescaled = true;
            }
        }
        // Of samples at the same time only the last counts, also as a predecessor.
        let predecessor = predecessor
            && samples
                .get(1)
                .is_some_and(|own| samples[0].event_ns < own.event_ns);
        let mut samples = SeriesData::Samples(samples);
        samples.settle();
        let SeriesData::Samples(samples) = samples else {
            unreachable!()
        };
        let change = match change(&samples, predecessor) {
            Ok(change) => change,
            Err(reason) => {
                *self.left_out.entry(reason).or_default() += 1;
                return;
            }
        };
        for note in change.notes.into_iter().flatten() {
            *self.notes.entry(note).or_default() += 1;
        }
        self.series += 1;
        self.resets += change.resets;
        let Some(h) = change.histogram else {
            self.increases.push(change.increase);
            self.rates.extend(change.rate);
            return;
        };
        match &mut self.histogram {
            Some(sum) => self.incompatible |= sum.add(&h, false).is_err(),
            none => *none = Some(h),
        }
    }
    fn sum(xs: &[f64]) -> Option<f64> {
        let sum = statistic("sum", xs.to_vec(), &[]).ok()?;
        (!xs.is_empty() && sum.is_finite()).then_some(sum)
    }
    #[must_use]
    pub fn increase(&self) -> Option<f64> {
        Self::sum(&self.increases)
    }
    /// Per second. None if the time that a series covers is unknown.
    #[must_use]
    pub fn rate(&self) -> Option<f64> {
        (self.rates.len() == self.increases.len())
            .then(|| Self::sum(&self.rates))
            .flatten()
    }
    /// What all series observed.
    pub fn histogram(&self) -> Result<Option<&Histogram>, &'static str> {
        if self.incompatible {
            return Err(INVALID);
        }
        Ok(self.histogram.as_ref())
    }
}
impl Histogram {
    /// The quantile, and whether it is only a lower bound since the last bucket
    /// has no upper one.
    pub fn quantile(&self, q: f64) -> Result<(f64, bool), &'static str> {
        let value = self.estimate("histogram_quantile", &[q])?;
        Ok((value, self.unbounded(q)))
    }
}
