//! Aggregates over the column `sample`: the growth of counters and quantiles of
//! histograms, with the arithmetic of the metric engine. A group gets each sample
//! with the one before it in its series, so that growth across the edge of a time
//! bucket counts, and so that missing or mixed up rows are found.

use super::sample::{self, Head, Key};
use crate::history::Quantile;
use crate::state::SqlState;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, exec_err, not_impl_err, plan_err};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::expressions::Literal;
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::{fmt, str};
use vela_compute::metric::Changes;
use vela_core::raw::Sample;

/// The lookback of the metric engine. An older predecessor counts and is noted.
const LOOKBACK_NS: u64 = 300_000_000_000;
/// What an allocated block or an entry of a map takes besides its content, about.
const BLOCK: usize = 48;

pub(super) fn register(ctx: &SessionContext, state: &Arc<SqlState>) {
    for call in [Call::Counter, Call::Histogram] {
        ctx.register_udaf(AggregateUDF::from(Function {
            call,
            signature: Signature::user_defined(Volatility::Immutable),
            state: Arc::clone(state),
        }));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Call {
    Counter,
    Histogram,
}

impl Call {
    fn name(self) -> &'static str {
        match self {
            Self::Counter => "counter_rate",
            Self::Histogram => "histogram_quantile",
        }
    }

    fn usage(self) -> &'static str {
        match self {
            Self::Counter => "counter_rate(sample, before)",
            Self::Histogram => "histogram_quantile(q, sample, before)",
        }
    }

    /// How many arguments come before `sample`.
    fn first(self) -> usize {
        usize::from(self == Self::Histogram)
    }

    /// Refuses kinds that have no such answer.
    fn check(self, kind: &str) -> Result<()> {
        let histogram = matches!(kind, "hist" | "hist+" | "exp" | "exp+");
        let counter = matches!(kind, "sum" | "sum+");
        match self {
            Self::Counter if counter => Ok(()),
            Self::Histogram if histogram => Ok(()),
            Self::Counter if histogram => exec_err!(
                "counter_rate: the metric is a histogram; histogram_quantile gives its count and sum too"
            ),
            Self::Counter if kind == "updown" => exec_err!(
                "counter_rate: the metric is a sum that can go down (monotonic = 0), so it has no resets and no rate; use its values"
            ),
            Self::Counter => exec_err!(
                "counter_rate: the metric is a gauge, not a counter; use its values, or keep only kind = 'sum'"
            ),
            Self::Histogram => {
                exec_err!(
                    "histogram_quantile: the metric is not a histogram; see metric_series.kind"
                )
            }
        }
    }
}

const BEFORE: &str = "take both from the view `samples`";

struct Function {
    call: Call,
    signature: Signature,
    state: Arc<SqlState>,
}
impl fmt::Debug for Function {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.call.name())
    }
}
impl PartialEq for Function {
    fn eq(&self, other: &Self) -> bool {
        self.call == other.call && Arc::ptr_eq(&self.state, &other.state)
    }
}
impl Eq for Function {}
impl Hash for Function {
    fn hash<H: Hasher>(&self, hasher: &mut H) {
        self.call.hash(hasher);
    }
}

impl AggregateUDFImpl for Function {
    fn name(&self) -> &str {
        self.call.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, given: &[DataType]) -> Result<Vec<DataType>> {
        if self.call == Call::Histogram
            && let Some(types) = Quantile::takes(given)
        {
            return Ok(types);
        }
        let (first, usage) = (self.call.first(), self.call.usage());
        if given.len() != first + 2 {
            let or = match self.call {
                Call::Counter => "",
                Call::Histogram => {
                    ", or histogram_quantile(q, hist) with a column ..._hist of a table view_..."
                }
            };
            return plan_err!("wrong number of arguments; use {usage}; {BEFORE}{or}");
        }
        if first == 1 && !given[0].is_numeric() {
            return plan_err!("{usage}: q must be a number from 0 to 1, not {}", given[0]);
        }
        for (name, given) in ["sample", "before"].iter().zip(&given[first..]) {
            if !given.is_string() && !given.is_null() {
                return plan_err!(
                    "{usage}: {name} is not of the column `sample` of `metrics` but {given}; {BEFORE}"
                );
            }
        }
        let mut types = vec![DataType::Float64; first];
        types.extend([DataType::Utf8, DataType::Utf8]);
        Ok(types)
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let name = format_state_name(args.name, "samples");
        Ok(vec![Field::new(name, DataType::Binary, true).into()])
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let q = match self.call {
            Call::Counter => 0.0,
            Call::Histogram => {
                let literal = args.exprs[0].downcast_ref::<Literal>().map(Literal::value);
                match literal {
                    Some(ScalarValue::Float64(Some(q))) if (0.0..=1.0).contains(q) => *q,
                    _ => {
                        return plan_err!(
                            "histogram_quantile: q must be a constant from 0 to 1, e.g. 0.95"
                        );
                    }
                }
            }
        };
        if args.exprs.len() == 2 && self.call == Call::Histogram {
            return Ok(Box::new(Quantile::new(q)));
        }
        Ok(Box::new(Group {
            call: self.call,
            q,
            of: None,
            series: BTreeMap::new(),
            heap: 0,
            state: Arc::clone(&self.state),
        }))
    }

    /// Only for a frame whose start moves: rows cannot be taken out again.
    fn create_sliding_accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        not_impl_err!(
            "{} works with GROUP BY, not over a moving window",
            self.call.name()
        )
    }

    /// The answer for an empty window frame or an empty correlated subquery.
    fn default_value(&self, _: &DataType) -> Result<ScalarValue> {
        Ok(ScalarValue::from(self.call.answer(
            0.0,
            &Changes::default(),
            0,
        )))
    }
}

/// The samples of one series in a group.
#[derive(Default)]
struct Own {
    /// Of each: the length, the key of the one before it (0 for none), the text.
    rows: Vec<u8>,
    count: usize,
    /// The first sample and the text of the one before it.
    first: Option<(Key, Option<Box<str>>)>,
}

impl Own {
    fn heap(&self) -> usize {
        let before = self.first.as_ref().and_then(|(_, before)| before.as_ref());
        self.rows.capacity() + before.map_or(0, |text| text.len() + BLOCK)
    }

    /// Adds rows as bytes and says how many bytes more this takes.
    fn push(&mut self, rows: &[&[u8]], count: usize, first: Key, before: Option<&str>) -> usize {
        let heap = self.heap();
        for part in rows {
            self.rows.extend_from_slice(part);
        }
        self.count += count;
        // Of a row that is there twice, one can have lost the sample before it.
        let better = self.first.as_ref().is_none_or(|(old, text)| {
            first < *old || first == *old && text.is_none() && before.is_some()
        });
        if better {
            self.first = Some((first, before.map(Into::into)));
        }
        (self.heap()).saturating_sub(heap)
    }
}

/// Reads what [`Own::rows`] and [`Accumulator::state`] hold.
struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8]> {
        let Some((now, rest)) = self.0.split_at_checked(n) else {
            return exec_err!("a damaged state of a metric function");
        };
        self.0 = rest;
        Ok(now)
    }
    fn number(&mut self) -> Result<u128> {
        let mut bytes = [0; 16];
        bytes.copy_from_slice(self.bytes(16)?);
        Ok(u128::from_le_bytes(bytes))
    }
    fn text(&mut self, n: usize) -> Result<&'a str> {
        str::from_utf8(self.bytes(n)?).map_err(|e| DataFusionError::External(e.into()))
    }
    fn row(&mut self) -> Result<Option<(Key, &'a str)>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let n = self.number()? as usize;
        let before = self.number()?;
        Ok(Some((before, self.text(n)?)))
    }
}

/// One group of rows.
struct Group {
    call: Call,
    q: f64,
    /// The metric and the kind of all samples.
    of: Option<(i64, Box<str>)>,
    series: BTreeMap<i64, Own>,
    heap: usize,
    state: Arc<SqlState>,
}
impl fmt::Debug for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} of {} series", self.call.name(), self.series.len())
    }
}

impl Group {
    fn read<'a>(&self, text: &'a str) -> Result<Head<'a>> {
        Head::of(text).map_or_else(
            || {
                exec_err!(
                    "{}: an argument is not of the column `sample` of `metrics`; {BEFORE}",
                    self.call.name()
                )
            },
            Ok,
        )
    }

    fn same_metric(&mut self, metric: i64, kind: &str) -> Result<()> {
        let name = self.call.name();
        match &self.of {
            Some((m, k)) if *m == metric && **k == *kind => Ok(()),
            Some((m, _)) if *m == metric => exec_err!(
                "{name}: one group has samples of different kind or temporality; add metric_series.kind and temporality to GROUP BY, or filter by them"
            ),
            Some(_) => exec_err!(
                "{name}: one group has samples of several metrics or units; filter by name, or add it to GROUP BY"
            ),
            None => {
                self.call.check(kind)?;
                self.of = Some((metric, kind.into()));
                Ok(())
            }
        }
    }

    fn series(&mut self, id: i64) -> &mut Own {
        self.series.entry(id).or_insert_with(|| {
            self.heap += size_of::<Own>() + BLOCK;
            Own::default()
        })
    }

    /// The samples of a series in order, once each, after the one before them.
    fn samples(&self, own: &Own, kind: &str, notes: &mut u64) -> Result<(Vec<Sample>, bool)> {
        let name = self.call.name();
        let mut rows = Vec::with_capacity(own.count);
        let mut reader = Reader(&own.rows);
        while let Some((before, text)) = reader.row()? {
            rows.push((self.read(text)?.key, before, text));
        }
        // Of equal ones, that with the sample before it is last.
        rows.sort_unstable();
        let mut texts = Vec::with_capacity(rows.len() + 1);
        let before = own.first.as_ref().and_then(|(_, text)| text.as_deref());
        if let Some(before) = before {
            let gap = rows.first().map_or(0, |row| sample::time_ns(row.0))
                - sample::time_ns(self.read(before)?.key);
            *notes += u64::from(gap > LOOKBACK_NS);
            texts.push(before);
        }
        let mut last = None;
        for (i, (key, before, text)) in rows.iter().enumerate() {
            if rows.get(i + 1).is_some_and(|next| next.0 == *key) {
                continue;
            }
            if last.is_some_and(|last| last != *before) {
                return exec_err!(
                    "{name}: a group must have all samples of a series between its first and its last; {BEFORE}, and GROUP BY and filters may only cut a series by time"
                );
            }
            last = Some(*key);
            texts.push(text);
        }
        let Some(series) = sample::series(kind) else {
            return exec_err!("{name}: an unknown kind of metric");
        };
        let samples = texts.into_iter().map(|text| sample::decode(text, &series));
        let Some(samples) = samples.collect() else {
            return exec_err!("{name}: a damaged sample");
        };
        Ok((samples, before.is_some()))
    }

    /// Memory to evaluate one series, on top of [`Accumulator::size`].
    fn scratch(&self, kind: &str) -> usize {
        // Text such as `0,` becomes a number, and one with its limits if exponential.
        let numbers = match kind {
            "exp" | "exp+" => 40,
            "hist" | "hist+" => 8,
            _ => 0,
        };
        let of = |own: &Own| own.count * 384 + own.rows.len() * numbers;
        self.series.values().map(of).max().unwrap_or(0)
    }
}

impl Accumulator for Group {
    fn update_batch(&mut self, columns: &[ArrayRef]) -> Result<()> {
        let first = self.call.first();
        let samples = columns[first].as_string::<i32>();
        let befores = columns[first + 1].as_string::<i32>();
        let name = self.call.name();
        for i in 0..samples.len() {
            if samples.is_null(i) {
                continue;
            }
            let text = samples.value(i);
            let head = self.read(text)?;
            self.same_metric(head.metric, head.kind)?;
            let before = befores.is_valid(i).then(|| befores.value(i));
            let mut before_key = 0;
            if let Some(before) = before {
                let before = self.read(before)?;
                if before.series_id != head.series_id {
                    return exec_err!("{name}: `before` is a sample of another series; {BEFORE}");
                }
                if before.key >= head.key {
                    return exec_err!("{name}: `before` is not earlier than its sample; {BEFORE}");
                }
                before_key = before.key;
            }
            let row = [
                &(text.len() as u128).to_le_bytes()[..],
                &before_key.to_le_bytes(),
                text.as_bytes(),
            ];
            let more = self.series(head.series_id).push(&row, 1, head.key, before);
            self.heap += more;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let kind = self.of.as_ref().map_or("", |(_, kind)| kind);
        let scratch = MemoryConsumer::new(self.call.name()).register(&self.state.memory);
        scratch.try_grow(self.scratch(kind))?;
        let mut scale = None;
        if kind.starts_with("exp") {
            for own in self.series.values() {
                let mut reader = Reader(&own.rows);
                let before = own.first.as_ref().and_then(|(_, text)| text.as_deref());
                let mut next = before.map(|text| (0, text));
                while let Some((_, text)) =
                    next.take().map_or_else(|| reader.row(), |b| Ok(Some(b)))?
                {
                    if let Some(new) = sample::scale(text) {
                        scale = Some(scale.map_or(new, |old: i32| old.min(new)));
                    }
                }
            }
        }
        let mut changes = Changes::new(scale);
        let mut silent = 0;
        for own in self.series.values() {
            if self.state.pace.expired() {
                return exec_err!("{}", vela_compute::EXHAUSTED);
            }
            let (samples, predecessor) = self.samples(own, kind, &mut silent)?;
            changes.add(samples, predecessor);
        }
        Ok(ScalarValue::from(
            self.call.answer(self.q, &changes, silent),
        ))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.heap
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut out = Vec::new();
        if let Some((metric, kind)) = &self.of {
            out.extend(metric.to_le_bytes());
            out.push(kind.len() as u8);
            out.extend(kind.as_bytes());
        }
        for (id, own) in &self.series {
            let Some((first, before)) = &own.first else {
                continue;
            };
            let before = before.as_deref().unwrap_or_default();
            out.extend(id.to_le_bytes());
            for number in [
                own.count as u128,
                *first,
                before.len() as u128,
                own.rows.len() as u128,
            ] {
                out.extend(number.to_le_bytes());
            }
            out.extend(before.as_bytes());
            out.extend(&own.rows);
        }
        Ok(vec![ScalarValue::Binary(Some(out))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let states: &BinaryArray = states[0].as_binary();
        for saved in states.iter().flatten().filter(|saved| !saved.is_empty()) {
            let mut reader = Reader(saved);
            let metric = reader.id()?;
            let n = usize::from(reader.bytes(1)?[0]);
            let kind = reader.text(n)?;
            self.same_metric(metric, kind)?;
            while !reader.0.is_empty() {
                let id = reader.id()?;
                let count = reader.number()? as usize;
                let first = reader.number()?;
                let (before, rows) = (reader.number()? as usize, reader.number()? as usize);
                let before = reader.text(before)?;
                let rows = reader.bytes(rows)?;
                let before = (!before.is_empty()).then_some(before);
                let more = self.series(id).push(&[rows], count, first, before);
                self.heap += more;
            }
        }
        Ok(())
    }
}

impl Reader<'_> {
    fn id(&mut self) -> Result<i64> {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(self.bytes(8)?);
        Ok(i64::from_le_bytes(bytes))
    }
}

/// What a reason of the metric engine means here.
fn explain(reason: &str) -> &'static str {
    match reason {
        "lost_predecessor" => {
            "have no sample before the group; what they grew up to their first sample is not counted (read from earlier on)"
        }
        "stale_boundary" => "ended in the group; what is before the end is not counted",
        "insufficient_observations" => "have fewer than two samples to compare",
        "non_finite_sample" => "have a value that is NaN or infinite",
        "integer_precision_loss" => "mix floats with integers too large for them",
        "arithmetic_overflow" => "are too large to add",
        "incompatible_histogram" => "have buckets that changed and cannot be compared",
        _ => "could not be evaluated",
    }
}

impl Call {
    fn answer(self, q: f64, changes: &Changes, silent: u64) -> String {
        let mut out = Map::new();
        let mut notes = Vec::new();
        out.insert("series".into(), changes.series.into());
        out.insert("resets".into(), changes.resets.into());
        for (reason, n) in &changes.left_out {
            notes.push(format!(
                "{reason}: {n} series left out: they {}",
                explain(reason)
            ));
        }
        for (reason, n) in &changes.notes {
            notes.push(format!("{reason}: {n} series {}", explain(reason)));
        }
        if silent > 0 {
            notes.push(format!(
                "long_silence: {silent} series had no sample for over 5 minutes before the group; what they grew since then is counted"
            ));
        }
        match self {
            Self::Counter => {
                let (increase, rate) = (changes.increase(), changes.rate());
                if increase.is_some() && rate.is_none() {
                    notes.push(
                        "unknown_interval: no rate, since delta samples do not say when they start"
                            .into(),
                    );
                }
                out.insert("increase".into(), json!(increase));
                out.insert("rate".into(), json!(rate));
            }
            Self::Histogram => {
                let histogram = changes.histogram();
                let known = histogram.ok().flatten();
                let value = known.map(|h| h.quantile(q));
                if changes.rescaled {
                    notes.push(
                        "rescaled: exponential histograms were merged at the lowest of their scales"
                            .into(),
                    );
                }
                match value {
                    Some(Ok((_, true))) => notes.push(
                        "above_last_bucket: the quantile is higher than the last bound; the value is that bound, or 0 if there are no bounds"
                            .into(),
                    ),
                    Some(Err("empty_histogram")) => {
                        notes.push("empty_histogram: there are no buckets with observations".into());
                    }
                    Some(Err(reason)) => notes.push(format!("{reason}: there is no quantile")),
                    _ => {}
                }
                if histogram.is_err() {
                    notes.push(
                        "incompatible_histogram: the series have different buckets; GROUP BY series_id, or by what sets the buckets"
                            .into(),
                    );
                }
                let value = value.and_then(Result::ok).map(|(value, _)| value);
                out.insert("value".into(), json!(value));
                out.insert("count".into(), json!(known.map(|h| h.count)));
                out.insert("sum".into(), json!(known.and_then(|h| h.sum)));
            }
        }
        if !notes.is_empty() {
            out.insert("notes".into(), notes.into());
        }
        Value::from(out).to_string()
    }
}

#[cfg(test)]
mod tests;
