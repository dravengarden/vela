//! The column `sample`: all that a metric function needs of a row, as one text.
//! It says itself which series, metric and kind it is of, so that a call cannot
//! mix them up. The text sorts by time and then by the order
//! in which samples were committed.

use std::fmt::{Display, Write as _};
use std::str::{FromStr, Split};
use std::sync::Arc;
use vela_core::raw::{Kind, Sample, SampleValue, Series, Temporality};
use vela_core::{Buckets, ExpHistogram, ExplicitHistogram};

/// Nanoseconds and the committed sequence, as hexadecimal digits.
const KEY: usize = 16 + 16;

/// Which sample of a series, in order.
pub(super) type Key = u128;

fn code(kind: Kind) -> &'static str {
    use Temporality::{Cumulative, Delta};
    match kind {
        Kind::Gauge => "gauge",
        Kind::Sum {
            monotonic: false, ..
        } => "updown",
        Kind::Sum {
            temporality: Cumulative,
            ..
        } => "sum",
        Kind::Sum {
            temporality: Delta, ..
        } => "sum+",
        Kind::Explicit(Cumulative) => "hist",
        Kind::Explicit(Delta) => "hist+",
        Kind::Exponential(Cumulative) => "exp",
        Kind::Exponential(Delta) => "exp+",
    }
}

pub(super) fn encode(sample: &Sample, sequence: u64, series_id: i64, metric: i64) -> String {
    let kind = code(sample.series.kind);
    let (at, start) = (sample.event_ns, sample.start_ns);
    let mut out = format!("{at:016x}{sequence:016x} {series_id} {metric} {kind} {start} ");
    // Writing to a string cannot fail.
    let _ = match &sample.value {
        SampleValue::Stale => write!(out, "stale"),
        SampleValue::Int(i) => write!(out, "int {i}"),
        SampleValue::Double(bits) => write!(out, "real {:?}", f64::from_bits(*bits)),
        SampleValue::Explicit(h) => write!(
            out,
            "hist {} {} {} {}",
            h.count,
            h.sum.map_or_else(|| "-".into(), |sum| format!("{sum:?}")),
            list(h.bounds.iter().map(|b| format!("{b:?}"))),
            list(&h.bucket_counts),
        ),
        SampleValue::Exponential(h) => write!(
            out,
            "exp {} {} {:?} {} {:?} {} {} {} {}",
            h.scale,
            h.count,
            h.sum,
            h.zero_count,
            h.zero_threshold,
            h.positive.offset,
            list(&h.positive.bucket_counts),
            h.negative.offset,
            list(&h.negative.bucket_counts),
        ),
    };
    out
}

fn list(items: impl IntoIterator<Item = impl Display>) -> String {
    let mut out = String::new();
    for item in items {
        let _ = write!(out, "{}{item}", if out.is_empty() { "" } else { "," });
    }
    if out.is_empty() {
        out.push('-');
    }
    out
}

/// What the text says about its series.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Head<'a> {
    pub key: Key,
    pub series_id: i64,
    pub metric: i64,
    pub kind: &'a str,
}

struct Words<'a>(Split<'a, char>);
impl<'a> Words<'a> {
    fn text(&mut self) -> Option<&'a str> {
        self.0.next()
    }
    fn get<T: FromStr>(&mut self) -> Option<T> {
        self.text()?.parse().ok()
    }
    fn list<T: FromStr>(&mut self) -> Option<Vec<T>> {
        match self.text()? {
            "-" => Some(Vec::new()),
            items => items.split(',').map(|item| item.parse().ok()).collect(),
        }
    }
}

fn head(text: &str) -> Option<(Head<'_>, Words<'_>)> {
    let (key, rest) = text.split_at_checked(KEY)?;
    let mut words = Words(rest.strip_prefix(' ')?.split(' '));
    let head = Head {
        key: Key::from_str_radix(key, 16).ok()?,
        series_id: words.get()?,
        metric: words.get()?,
        kind: words.text()?,
    };
    Some((head, words))
}

impl<'a> Head<'a> {
    /// `None` if this is not a text of the column.
    pub fn of(text: &'a str) -> Option<Self> {
        Some(head(text)?.0)
    }
}

/// The nanoseconds of a key.
pub(super) fn time_ns(key: Key) -> u64 {
    (key >> 64) as u64
}

/// The scale of an exponential histogram.
pub(super) fn scale(text: &str) -> Option<i32> {
    let (_, mut words) = head(text)?;
    words.text()?;
    (words.text()? == "exp").then(|| words.get())?
}

/// A series of a kind, for samples that need no more than that.
pub(super) fn series(kind: &str) -> Option<Arc<Series>> {
    use Temporality::{Cumulative, Delta};
    let sum = |temporality| Kind::Sum {
        temporality,
        monotonic: true,
    };
    let kind = match kind {
        "sum" => sum(Cumulative),
        "sum+" => sum(Delta),
        "hist" => Kind::Explicit(Cumulative),
        "hist+" => Kind::Explicit(Delta),
        "exp" => Kind::Exponential(Cumulative),
        "exp+" => Kind::Exponential(Delta),
        _ => return None,
    };
    let empty: Arc<str> = "".into();
    Some(Arc::new(Series {
        service: Arc::clone(&empty),
        resource: Arc::default(),
        resource_schema: Arc::clone(&empty),
        scope: String::new(),
        scope_version: String::new(),
        scope_schema: String::new(),
        scope_labels: vela_core::raw::Labels::new(),
        name: Arc::clone(&empty),
        unit: empty,
        labels: vela_core::raw::Labels::new(),
        kind,
    }))
}

pub(super) fn decode(text: &str, series: &Arc<Series>) -> Option<Sample> {
    let (head, mut words) = head(text)?;
    let start_ns = words.get()?;
    let value = match words.text()? {
        "stale" => SampleValue::Stale,
        "int" => SampleValue::Int(words.get()?),
        "real" => SampleValue::Double(words.get::<f64>()?.to_bits()),
        "hist" => SampleValue::Explicit(Box::new(ExplicitHistogram {
            count: words.get()?,
            sum: match words.text()? {
                "-" => None,
                sum => Some(sum.parse().ok()?),
            },
            min: None,
            max: None,
            bounds: words.list()?,
            bucket_counts: words.list()?,
        })),
        "exp" => {
            let (scale, count, sum) = (words.get()?, words.get()?, words.get()?);
            let (zero_count, zero_threshold) = (words.get()?, words.get()?);
            let mut buckets = || {
                Some(Buckets {
                    offset: words.get()?,
                    bucket_counts: words.list()?,
                })
            };
            SampleValue::Exponential(Box::new(ExpHistogram {
                scale,
                count,
                sum,
                zero_count,
                zero_threshold,
                positive: buckets()?,
                negative: buckets()?,
                ..ExpHistogram::default()
            }))
        }
        _ => return None,
    };
    let event_ns = time_ns(head.key);
    Some(Sample {
        series: Arc::clone(series),
        start_ns,
        event_ns,
        received_ns: event_ns,
        explicit_time: true,
        flags: u32::from(matches!(value, SampleValue::Stale)),
        value,
    })
}
