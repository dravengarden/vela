use super::super::tests::{T0, TempDir, double, request, rows, sample as point, series, write};
use super::*;
use crate::execute_sql;
use crate::state::resolve_dirs;
use datafusion::arrow::array::StringArray;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use std::path::Path;
use vela_compute::metric::{Dataset, Grid, MetricPlanV1};
use vela_core::raw::{Kind, SampleValue as V, Series, Temporality};
use vela_core::{ExpHistogram, ExplicitHistogram};

/// The time buckets of the comparison.
const WINDOW: u64 = 60_000;
/// The view `samples`, but with all columns, so that a filter can spoil it.
const PAIRS: &str = "(SELECT *, lag(sample) OVER (PARTITION BY series_id ORDER BY sample) AS before
    FROM metrics) AS m";

/// Deterministic numbers below a bound.
struct Random(u64);
impl Random {
    fn below(&mut self, n: u64) -> u64 {
        let next = self.0.wrapping_mul(6_364_136_223_846_793_005);
        self.0 = next.wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i as u64 + 1) as usize);
        }
    }
}

fn counter(temporality: Temporality) -> Kind {
    Kind::Sum {
        temporality,
        monotonic: true,
    }
}

/// The bounds of explicit histograms; exponential ones have as many buckets.
const BOUNDS: [f64; 4] = [1.0, 2.5, 7.1, 20.0];

fn distribution(kind: Kind, counts: &[u64; 5], sum: f64) -> V {
    let count = counts.iter().sum();
    if matches!(kind, Kind::Explicit(_)) {
        return V::Explicit(Box::new(ExplicitHistogram {
            count,
            sum: Some(sum),
            min: None,
            max: None,
            bounds: BOUNDS.into(),
            bucket_counts: counts.into(),
        }));
    }
    let mut h = ExpHistogram {
        scale: 1,
        count,
        sum,
        zero_count: counts[0],
        zero_threshold: 0.001,
        min: f64::NAN,
        max: f64::NAN,
        ..ExpHistogram::default()
    };
    h.positive.offset = -1;
    h.positive.bucket_counts = counts[1..4].into();
    h.negative.bucket_counts = counts[4..].into();
    V::Exponential(Box::new(h))
}

/// A series over some 40 minutes in order of time, with resets that a lower
/// value or only a new start shows, gaps, markers and repeated times.
fn history(series: &Arc<Series>, floats: bool, seed: u64) -> Vec<Sample> {
    let mut random = Random(seed);
    let mut out: Vec<Sample> = Vec::new();
    let (mut at, mut start, mut total, mut sum) = (0, 0, 1_u64 << 54, 0.0);
    let mut counts = [0; 5];
    while at < 40 * 60_000 {
        at += match random.below(40) {
            0 => 60_000 * (1 + random.below(9)),
            1 => 0,
            // Sometimes on the edge of a bucket.
            2..8 => WINDOW - at % WINDOW,
            _ => 5_000 + random.below(15_000),
        };
        match random.below(25) {
            0 => start = (at.max(2) - 1) * 1_000_000,
            1 => (total, sum, counts) = (random.below(9), 0.5, [0; 5]),
            _ => {}
        }
        total += random.below(50);
        sum += random.below(700) as f64 / 7.0;
        counts[random.below(5) as usize] += random.below(9);
        let value = match series.kind {
            _ if random.below(30) == 0 => V::Stale,
            Kind::Gauge | Kind::Sum { .. } if floats => double(sum),
            Kind::Gauge | Kind::Sum { .. } => V::Int(total.cast_signed()),
            kind => distribution(kind, &counts, sum),
        };
        let mut next = point(series, at * 1_000_000, value);
        next.start_ns = T0 * 1_000_000 + start;
        out.push(next);
    }
    out
}

/// Stores the samples of all series in an order that is not that of time, part
/// of them still in the log. Of one time, the later sample stays the later one.
fn store(dir: &Path, all: &[Vec<Sample>], random: &mut Random) {
    let mut times: Vec<_> = all.iter().flatten().map(|s| s.event_ns).collect();
    times.sort_unstable();
    times.dedup();
    random.shuffle(&mut times);
    let rows: Vec<_> = times
        .iter()
        .flat_map(|at| all.iter().flatten().filter(move |s| s.event_ns == *at))
        .cloned()
        .collect();
    let half = rows.len() / 2;
    write(dir, rows[..half].to_vec(), true);
    write(dir, rows[half..].to_vec(), false);
}

/// What the metric engine answers for the bucket that ends at `end`: the value
/// and which reasons it gives.
fn engine(
    all: &[Vec<Sample>],
    host: Option<&str>,
    end: u64,
    lookback: u64,
    ops: &[Value],
) -> (Option<f64>, Vec<String>) {
    let mut matchers = vec![json!({ "key": "__name__", "op": "=", "value": "m" })];
    matchers.extend(host.map(|h| json!({ "key": "resource.host.name", "op": "=", "value": h })));
    let mut nodes = vec![json!({ "op": "select", "window_ms": WINDOW, "matchers": matchers })];
    nodes.extend(ops.iter().cloned());
    let plan = json!({ "version": 1, "nodes": nodes, "lookback_ms": lookback });
    let plan: MetricPlanV1 = serde_json::from_value(plan).unwrap();
    let plan = plan.check().unwrap();
    let mut data = Dataset::default();
    let pace = vela_fs::interactive();
    data.load(&plan, all.iter().flatten().cloned(), &pace)
        .unwrap();
    let grid = Grid {
        from_ms: end,
        to_ms: end,
        step_ms: 1,
    };
    let mut out = plan.run(grid, &data, &pace).unwrap();
    let step = out.steps.remove(0);
    assert!(step.rows.len() <= 1);
    let value = step.rows.first().map(|row| row.samples[0].value);
    let said = ["lost_predecessor", "stale_boundary"];
    let reasons = step.quality.reasons.into_iter();
    let reasons = reasons.filter(|r| said.contains(&r.as_str())).collect();
    (value, reasons)
}

fn has(answer: &Value, note: &str) -> bool {
    let notes = answer["notes"].as_array().into_iter().flatten();
    notes.into_iter().any(|n| {
        let text = n.as_str().unwrap();
        text.starts_with(note) && !text.contains("left out")
    })
}

fn same(got: &Value, want: Option<f64>, what: &str) {
    match (got.as_f64(), want) {
        (None, None) => {}
        // The order in which series are added can change the last digit.
        (Some(a), Some(b)) if (a - b).abs() <= 1e-12 * b.abs() => {}
        (a, b) => panic!("{what}: {a:?} instead of {b:?}"),
    }
}

/// The answers of `call` by bucket: the end of the bucket and the object. Buckets
/// hold their end, as the windows of the engine do.
fn buckets(dir: &Path, call: &str, filter: &str) -> Vec<(u64, Value)> {
    let sql = format!(
        "SELECT ((ts_ms - 1) / {WINDOW} + 1) * {WINDOW} AS \"end\", {call} AS a
         FROM samples AS m {filter} GROUP BY 1 ORDER BY 1"
    );
    let rows = rows(&sql, dir);
    let read = |row: &Value| {
        let answer = serde_json::from_str(row["a"].as_str().unwrap()).unwrap();
        (row["end"].as_u64().unwrap(), answer)
    };
    rows.iter().map(read).collect()
}

#[test]
fn cumulative_answers_equal_the_metric_engine() {
    use Temporality::Cumulative;
    let kinds = [
        (counter(Cumulative), false),
        (counter(Cumulative), true),
        (Kind::Explicit(Cumulative), false),
        (Kind::Exponential(Cumulative), false),
    ];
    let (mut answers, mut resets, mut lost, mut stale, mut silent) = (0, 0, 0, 0, 0);
    for (k, (kind, floats)) in kinds.into_iter().enumerate() {
        let tmp = TempDir::new(&format!("engine-{k}"));
        let hosts = ["a", "b", "c"];
        let all: Vec<_> = (0..3)
            .map(|i| {
                let series = series("api", "m", hosts[i], kind);
                history(&series, floats, 7 + 10 * k as u64 + i as u64)
            })
            .collect();
        store(&tmp.0, &all, &mut Random(k as u64));
        for host in [None, Some("a"), Some("b"), Some("c")] {
            let filter = host.map_or(String::new(), |host| {
                format!(
                    "JOIN metric_series s ON s.series_id = m.series_id
                     WHERE s.resource ->> 'host.name' = '{host}'"
                )
            });
            let counter = matches!(kind, Kind::Sum { .. });
            let call = if counter {
                "counter_rate(sample, before)"
            } else {
                "histogram_quantile(0.9, sample, before)"
            };
            for (end, got) in buckets(&tmp.0, call, &filter) {
                let what = format!("{kind:?} {host:?} {end}: {got}");
                let op = |op: &str| json!({ "op": op, "args": [0] });
                let sum = json!({ "op": "sum", "args": [1] });
                // As far back as the data goes, and the usual lookback, which is
                // the same unless the answer says that a series was silent.
                let usual = (!has(&got, "long_silence")).then_some(300_000);
                silent += u64::from(usual.is_none());
                for lookback in [Some(86_400_000), usual].into_iter().flatten() {
                    let ask = |ops: &[Value]| engine(&all, host, end, lookback, ops);
                    if counter {
                        let (increase, reasons) = ask(&[op("increase"), sum.clone()]);
                        same(&got["increase"], increase, &what);
                        let (rate, _) = ask(&[op("rate"), sum.clone()]);
                        same(&got["rate"], rate, &what);
                        answers += u64::from(rate.is_some());
                        for reason in ["lost_predecessor", "stale_boundary"] {
                            if has(&got, reason) {
                                assert!(reasons.contains(&reason.into()), "{what} {reasons:?}");
                            }
                        }
                        for reason in reasons {
                            let notes = got["notes"].to_string();
                            // It can have left the series out for another reason.
                            assert!(
                                notes.contains(&reason) || notes.contains("insufficient"),
                                "{what} {reason}"
                            );
                        }
                    } else {
                        let q = json!({ "op": "literal", "number": 0.9 });
                        let (value, _) = ask(&[
                            op("increase"),
                            sum.clone(),
                            q,
                            json!({ "op": "histogram_quantile", "args": [3, 2] }),
                        ]);
                        same(&got["value"], value, &what);
                        answers += u64::from(value.is_some());
                        for (field, name) in
                            [("count", "histogram_count"), ("sum", "histogram_sum")]
                        {
                            let read = json!({ "op": name, "args": [2] });
                            let (value, _) = ask(&[op("increase"), sum.clone(), read]);
                            same(&got[field], value, &what);
                        }
                    }
                    if host.is_some() {
                        let (n, _) = ask(&[op("resets")]);
                        if let Some(n) = n {
                            same(&got["resets"], Some(n), &what);
                        }
                    }
                }
                resets += got["resets"].as_u64().unwrap();
                lost += u64::from(has(&got, "lost_predecessor"));
                stale += u64::from(has(&got, "stale_boundary"));
            }
        }
    }
    // The data has all that can go wrong.
    assert!(answers > 800, "{answers}");
    let seen = [resets, lost, stale, silent];
    assert!(seen.iter().all(|n| *n > 10), "{seen:?}");
}

/// The delta samples of a cumulative series without resets.
fn deltas(all: &[Sample], kind: Kind) -> Vec<Sample> {
    let mut of = Series::clone(&all[0].series);
    (of.kind, of.name) = (kind, "d".into());
    let of = Arc::new(of);
    let numbers = |v: &V| match v {
        V::Int(i) => vec![i.cast_unsigned()],
        V::Explicit(h) => h.bucket_counts.clone(),
        V::Exponential(h) => {
            let (up, down) = (&h.positive.bucket_counts, &h.negative.bucket_counts);
            [&[h.zero_count], &up[..], &down[..]].concat()
        }
        _ => unreachable!(),
    };
    let pairs = all.windows(2).map(|w| {
        let less: Vec<_> = numbers(&w[1].value)
            .iter()
            .zip(numbers(&w[0].value))
            .map(|(new, old)| new - old)
            .collect();
        let value = match kind {
            Kind::Sum { .. } => V::Int(less[0].cast_signed()),
            kind => distribution(kind, &less.try_into().unwrap(), 0.0),
        };
        Sample {
            series: Arc::clone(&of),
            start_ns: w[0].event_ns,
            value,
            ..w[1].clone()
        }
    });
    pairs.collect()
}

#[test]
fn delta_answers_equal_those_of_the_same_cumulative_data() {
    use Temporality::{Cumulative, Delta};
    for (k, (cumulative, delta)) in [
        (counter(Cumulative), counter(Delta)),
        (Kind::Explicit(Cumulative), Kind::Explicit(Delta)),
        (Kind::Exponential(Cumulative), Kind::Exponential(Delta)),
    ]
    .into_iter()
    .enumerate()
    {
        let tmp = TempDir::new(&format!("delta-{k}"));
        let mut random = Random(k as u64 + 3);
        let mut all = Vec::new();
        for host in ["a", "b"] {
            let series = series("api", "m", host, cumulative);
            let (mut at, mut total, mut counts) = (0, 0, [0; 5]);
            let samples: Vec<_> = (0..200)
                .map(|_| {
                    at += 3_000 + random.below(9_000);
                    total += random.below(1_000).cast_signed();
                    counts[random.below(5) as usize] += 1 + random.below(9);
                    let value = match cumulative {
                        Kind::Sum { .. } => V::Int(total),
                        kind => distribution(kind, &counts, 0.0),
                    };
                    point(&series, at * 1_000_000, value)
                })
                .collect();
            all.push(deltas(&samples, delta));
            all.push(samples);
        }
        store(&tmp.0, &all, &mut random);
        let call = match cumulative {
            Kind::Sum { .. } => "counter_rate(sample, before)",
            _ => "histogram_quantile(0.5, sample, before)",
        };
        let of = |name: &str| buckets(&tmp.0, call, &format!("WHERE name = '{name}'"));
        let (cumulative, delta) = (of("m"), of("d"));
        assert!(cumulative.len() > 15);
        // The first delta counts from its start, as the first cumulative one does not.
        for (m, d) in cumulative.iter().zip(&delta).skip(1) {
            assert_eq!(m.0, d.0);
            for field in ["increase", "rate", "value", "count", "sum", "series"] {
                same(
                    &d.1[field],
                    m.1[field].as_f64(),
                    &format!("{field}: {d:?} {m:?}"),
                );
            }
            let notes = d.1["notes"].as_array();
            let high = |n: &Value| n.as_str().unwrap().starts_with("above_last_bucket");
            assert!(notes.is_none_or(|n| n.iter().all(high)), "{d:?}");
        }
        if k == 0 {
            // The metric engine adds up delta samples too.
            let mut total = 0;
            for (end, got) in &delta {
                let op = json!({ "op": "sum_over_time", "args": [0] });
                let mut own = [all[0].clone(), all[2].clone()];
                for s in own.iter_mut().flatten() {
                    Arc::make_mut(&mut s.series).name = "m".into();
                }
                let sum = json!({ "op": "sum", "args": [1] });
                let (want, _) = engine(&own, None, *end, 300_000, &[op, sum]);
                same(&got["increase"], want, "sum_over_time");
                total += 1;
            }
            assert!(total > 15);
        }
    }
}

/// One accumulator for each part, joined in the order of the parts.
fn merged(call: Call, parts: &[Vec<(String, Option<String>)>]) -> Result<String> {
    let memory: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
    let state = Arc::new(SqlState::new(
        None,
        resolve_dirs(None, &[], &[]),
        (None, None),
        false,
        Arc::new(vela_fs::interactive()),
        memory,
    ));
    let group = || Group {
        call,
        q: 0.9,
        of: None,
        series: BTreeMap::new(),
        heap: 0,
        state: Arc::clone(&state),
    };
    let mut all = group();
    for part in parts {
        let mut group = group();
        for rows in part.chunks(5) {
            let samples: StringArray = rows.iter().map(|r| Some(&r.0)).collect();
            let befores: StringArray = rows.iter().map(|r| r.1.as_ref()).collect();
            let mut columns: Vec<ArrayRef> = vec![Arc::new(samples), Arc::new(befores)];
            if call == Call::Histogram {
                columns.insert(0, Arc::clone(&columns[0]));
            }
            group.update_batch(&columns)?;
        }
        let held: usize = group.series.values().map(|own| own.rows.capacity()).sum();
        assert!(group.size() >= held);
        let saved = group.state()?;
        let [ScalarValue::Binary(Some(saved))] = &saved[..] else {
            panic!("{saved:?}")
        };
        all.merge_batch(&[Arc::new(BinaryArray::from_vec(vec![saved]))])?;
    }
    let ScalarValue::Utf8(Some(text)) = all.evaluate()? else {
        panic!()
    };
    Ok(text)
}

#[test]
fn partitions_order_and_repeated_rows_do_not_change_the_text() {
    use Temporality::Cumulative;
    for (call, kind) in [
        (Call::Counter, counter(Cumulative)),
        (Call::Histogram, Kind::Exponential(Cumulative)),
    ] {
        let mut pairs = Vec::new();
        for id in 1..4 {
            let series = series("api", "m", "a", kind);
            let mut before = None;
            for (i, s) in history(&series, true, id).iter().enumerate() {
                let text = sample::encode(s, i as u64, id.cast_signed(), 1);
                pairs.push((text.clone(), before.replace(text)));
            }
        }
        let one = merged(call, &[pairs.clone()]).unwrap();
        assert!(one.contains("\"series\":3"), "{one}");
        let mut random = Random(5);
        for parts in [1, 2, 7] {
            // A join can give a row twice.
            pairs.extend_from_within(..40);
            random.shuffle(&mut pairs);
            let parts: Vec<_> = pairs
                .chunks(pairs.len().div_ceil(parts))
                .map(<[_]>::to_vec)
                .collect();
            assert_eq!(merged(call, &parts).unwrap(), one);
        }
        // Without one row in the middle, the answer would be too low.
        pairs.sort_unstable();
        pairs.dedup();
        pairs.remove(pairs.len() / 2);
        let error = merged(call, &[pairs]).unwrap_err().to_string();
        assert!(error.contains("must have all samples"), "{error}");
    }
}

#[test]
fn a_sample_keeps_its_value() {
    let kinds = [
        (counter(Temporality::Delta), V::Int(i64::MIN)),
        (counter(Temporality::Cumulative), double(-0.0)),
        (counter(Temporality::Cumulative), double(f64::MIN_POSITIVE)),
        (counter(Temporality::Cumulative), double(f64::NEG_INFINITY)),
        (counter(Temporality::Cumulative), double(1.0 / 3.0)),
        (Kind::Explicit(Temporality::Delta), V::Stale),
        (
            Kind::Explicit(Temporality::Delta),
            distribution(Kind::Explicit(Temporality::Delta), &[0, 1, 2, 3, 4], 0.1),
        ),
        (
            Kind::Explicit(Temporality::Cumulative),
            V::Explicit(Box::new(ExplicitHistogram {
                count: u64::MAX,
                sum: None,
                min: None,
                max: None,
                bounds: vec![],
                bucket_counts: vec![],
            })),
        ),
        (
            Kind::Exponential(Temporality::Cumulative),
            distribution(
                Kind::Exponential(Temporality::Cumulative),
                &[5, 0, 2, 3, 4],
                1e300,
            ),
        ),
    ];
    for (kind, value) in kinds {
        let sent = point(&series("api", "m", "a", kind), 7, value);
        let text = sample::encode(&sent, 9, 12, 11);
        let head = Head::of(&text).unwrap();
        assert_eq!((head.series_id, head.metric), (12, 11));
        assert_eq!(sample::time_ns(head.key), sent.event_ns);
        let of = sample::series(head.kind).unwrap();
        assert_eq!(of.kind, kind);
        let got = sample::decode(&text, &of).unwrap();
        assert_eq!((got.start_ns, got.flags), (sent.start_ns, sent.flags));
        // Without the least and the greatest value, as text since NaN is not equal.
        let plain = |mut value: V| {
            if let V::Exponential(h) = &mut value {
                (h.min, h.max) = (f64::NAN, f64::NAN);
            }
            format!("{value:?}")
        };
        assert_eq!(plain(got.value), plain(sent.value), "{text}");
    }
    for text in [
        "",
        "5",
        "é",
        "0000000000000001000000000000000g 1 1 sum 0 int 5",
    ] {
        assert!(Head::of(text).is_none(), "{text}");
    }
}

fn error(dir: &Path, sql: &str) -> String {
    match execute_sql(request(sql, dir)) {
        Err(error) => error.to_string(),
        Ok(out) => panic!("{sql}: {:?}", out.rows),
    }
}

/// Some samples of a metric, 10 seconds apart.
fn some(name: &str, host: &str, kind: Kind, values: impl IntoIterator<Item = V>) -> Vec<Sample> {
    let series = series("api", name, host, kind);
    let values = values.into_iter().enumerate();
    values
        .map(|(i, v)| point(&series, (i as u64 + 1) * 10_000_000_000, v))
        .collect()
}

#[test]
fn what_has_no_right_answer_is_refused() {
    use Temporality::{Cumulative, Delta};
    let tmp = TempDir::new("refused");
    let ints = || (1..6).map(V::Int);
    let hist = |t| (1..6).map(move |i| distribution(Kind::Explicit(t), &[i; 5], 0.0));
    let updown = Kind::Sum {
        temporality: Cumulative,
        monotonic: false,
    };
    let mut all = [
        some("gauge", "a", Kind::Gauge, ints()),
        some("updown", "a", updown, ints()),
        some("one", "a", counter(Cumulative), ints()),
        some("two", "a", counter(Cumulative), ints()),
        some("both", "a", counter(Cumulative), ints()),
        some("both", "b", counter(Delta), ints()),
        some("pair", "a", counter(Cumulative), ints()),
        some("pair", "b", counter(Cumulative), ints()),
        some("hist", "a", Kind::Explicit(Cumulative), hist(Cumulative)),
        some("hist", "b", Kind::Explicit(Delta), hist(Delta)),
    ]
    .concat();
    let bytes = |s: &Sample| {
        let mut other = s.clone();
        Arc::make_mut(&mut other.series).unit = "By".into();
        Arc::make_mut(&mut other.series).name = "units".into();
        let mut one = s.clone();
        Arc::make_mut(&mut one.series).name = "units".into();
        [one, other]
    };
    let more: Vec<_> = all[10..15].iter().flat_map(bytes).collect();
    all.extend(more);
    write(&tmp.0, all, true);
    let rate = "counter_rate(sample, before)";
    let quantile = "histogram_quantile(0.5, sample, before)";
    for (call, filter, want) in [
        (rate, "name = 'gauge'", "is a gauge"),
        (rate, "name = 'updown'", "can go down"),
        (rate, "name = 'hist'", "is a histogram"),
        (rate, "name IN ('one', 'two')", "several metrics or units"),
        (rate, "name = 'units'", "several metrics or units"),
        (rate, "name = 'both'", "different kind or temporality"),
        (quantile, "name = 'hist'", "different kind or temporality"),
        (quantile, "name = 'one'", "not a histogram"),
        (rate, "name = 'one' AND value <> 3", "must have all samples"),
        (
            "counter_rate(sample, NULL)",
            "name = 'one'",
            "must have all samples",
        ),
        (
            "counter_rate(sample, sample)",
            "name = 'one'",
            "not earlier",
        ),
        (
            "counter_rate(name, before)",
            "name = 'one'",
            "not of the column `sample`",
        ),
        (
            "counter_rate(value, before)",
            "name = 'one'",
            "not of the column `sample`",
        ),
        (
            "counter_rate(sample)",
            "name = 'one'",
            "use counter_rate(sample, before)",
        ),
        (
            "histogram_quantile(95, sample, before)",
            "name = 'hist'",
            "from 0 to 1",
        ),
        (
            "histogram_quantile(value, sample, before)",
            "name = 'hist'",
            "a constant",
        ),
        (
            "histogram_quantile(sample, before, 0.5)",
            "name = 'hist'",
            "use",
        ),
    ] {
        let got = error(
            &tmp.0,
            &format!("SELECT {call} AS a FROM {PAIRS} WHERE {filter}"),
        );
        assert!(got.contains(want), "{call} {filter}: {got}");
    }
    // The sample before is that of another series, or the next one.
    for (order, want) in [
        ("ORDER BY sample", "of another series"),
        ("PARTITION BY series_id ORDER BY sample DESC", "not earlier"),
    ] {
        let got = error(
            &tmp.0,
            &format!(
                "SELECT {rate} FROM (SELECT *, lag(sample) OVER ({order}) AS before
                 FROM metrics WHERE name = 'pair')"
            ),
        );
        assert!(got.contains(want), "{order}: {got}");
    }
    // Not one range of time.
    let odd = format!(
        "SELECT {rate} FROM samples AS m WHERE name = 'one' GROUP BY (ts_ms - {T0}) / 10000 % 2"
    );
    assert!(error(&tmp.0, &odd).contains("only cut a series by time"));
}

/// The only answer of a call over one metric.
fn answer(dir: &Path, call: &str, filter: &str) -> Value {
    let rows = rows(
        &format!("SELECT {call} AS a FROM {PAIRS} WHERE {filter}"),
        dir,
    );
    serde_json::from_str(rows[0]["a"].as_str().unwrap()).unwrap()
}

#[test]
fn what_weakens_an_answer_is_in_it() {
    use Temporality::{Cumulative, Delta};
    let tmp = TempDir::new("notes");
    let explicit = Kind::Explicit(Delta);
    let exponential = Kind::Exponential(Delta);
    let buckets = |bounds: Vec<f64>, counts: Vec<u64>| {
        V::Explicit(Box::new(ExplicitHistogram {
            count: counts.iter().sum(),
            sum: None,
            min: None,
            max: None,
            bounds,
            bucket_counts: counts,
        }))
    };
    let scaled = |scale, offset, counts: &[u64]| {
        let mut h = ExpHistogram {
            scale,
            count: counts.iter().sum(),
            min: f64::NAN,
            max: f64::NAN,
            ..ExpHistogram::default()
        };
        h.positive.offset = offset;
        h.positive.bucket_counts = counts.into();
        V::Exponential(Box::new(h))
    };
    let mut unknown = some("unknown", "a", counter(Delta), [V::Int(3)]);
    unknown[0].start_ns = 0;
    let nan = [double(1.0), double(f64::NAN), double(2.0)];
    write(
        &tmp.0,
        [
            some("once", "a", counter(Cumulative), [V::Int(3)]),
            some("nan", "a", counter(Cumulative), nan),
            unknown,
            some("high", "a", explicit, [buckets(vec![1.0], vec![1, 9])]),
            some("plain", "a", explicit, [buckets(vec![], vec![4])]),
            some("mixed", "a", explicit, [buckets(vec![1.0], vec![1, 9])]),
            some("mixed", "b", explicit, [buckets(vec![2.0], vec![1, 9])]),
            // Values in (2, 4], in (1, 2] and in (2, 2.83].
            some("scales", "a", exponential, [scaled(0, 1, &[4])]),
            some("scales", "b", exponential, [scaled(1, 1, &[2, 2])]),
            some(
                "ended",
                "a",
                counter(Delta),
                [V::Int(3), V::Stale, V::Int(4)],
            ),
        ]
        .concat(),
        true,
    );
    let ask = |call: &str, name: &str| answer(&tmp.0, call, &format!("name = '{name}'"));
    let check = |got: &Value, want: Value, note: &str| {
        for (field, value) in want.as_object().unwrap() {
            assert_eq!(&got[field], value, "{field}: {got}");
        }
        assert!(got["notes"].to_string().contains(note), "{note}: {got}");
    };
    let rate = |name| ask("counter_rate(sample, before)", name);
    let null = json!({ "increase": null, "rate": null, "series": 0 });
    check(&rate("once"), null.clone(), "insufficient_observations: 1");
    check(&rate("nan"), null.clone(), "non_finite_sample: 1");
    check(&rate("nothing"), null, "null");
    let want = json!({ "increase": 3.0, "rate": null });
    check(&rate("unknown"), want, "unknown_interval");
    check(
        &rate("ended"),
        json!({ "increase": 4.0 }),
        "stale_boundary: 1",
    );

    let median = |name| ask("histogram_quantile(0.5, sample, before)", name);
    let want = json!({ "value": 1.0, "count": 10.0 });
    check(&median("high"), want, "above_last_bucket");
    check(
        &median("plain"),
        json!({ "count": 4.0 }),
        "above_last_bucket",
    );
    let null = json!({ "value": null, "count": null, "series": 2 });
    check(&median("mixed"), null, "incompatible_histogram");
    // Both at scale 0: 2 in (1, 2] and 6 in (2, 4].
    let want = json!({ "count": 8.0, "series": 2 });
    let got = median("scales");
    check(&got, want, "rescaled");
    same(&got["value"], Some(2.0 * 2f64.powf(1.0 / 3.0)), "rescaled");
    let least = ask("histogram_quantile(0, sample, before)", "scales");
    same(&least["value"], Some(1.0), "q = 0");
    let most = ask("histogram_quantile(1, sample, before)", "scales");
    same(&most["value"], Some(4.0), "q = 1");
}

/// The statement in `functions.txt`.
#[test]
fn the_example_of_the_schema_text_runs() {
    let tmp = TempDir::new("example");
    let name = "http.requests";
    let kind = counter(Temporality::Cumulative);
    let mut samples = some(name, "a", kind, (0..90).map(|i| V::Int(i * 20 % 700 + 20)));
    // Two samples in one millisecond, later one first.
    let mut close = samples[88].clone();
    close.event_ns += 400_000;
    samples.insert(88, close);
    write(&tmp.0, samples, true);
    let text = crate::schema_ddl();
    let example = text.split("JSON objects too.\n").nth(1).unwrap();
    let example = example.split("-- For a label").next().unwrap();
    let example = example.replace("--", "");
    let got = rows(&example, &tmp.0);
    assert!(got.len() >= 3, "{got:?}");
    for row in &got {
        let rate: f64 = row["per_second"].as_str().unwrap().parse().unwrap();
        same(&json!(rate), Some(2.0), &row.to_string());
    }
    let labels = "SELECT labels ->> 'env' AS env, json_get_float(counter_rate(sample, before), 'increase') AS n
         FROM samples AS m JOIN metric_series USING (series_id) GROUP BY env";
    assert_eq!(
        rows(labels, &tmp.0),
        [json!({ "env": "prod", "n": 1780.0 })]
    );
}

/// Time and memory have their limits here too.
#[test]
fn many_samples() {
    let tmp = TempDir::new("many-pairs");
    let kind = counter(Temporality::Cumulative);
    let samples = (0..20)
        .flat_map(|host| some("m", &host.to_string(), kind, (0..5_000).map(V::Int)))
        .collect();
    write(&tmp.0, samples, true);
    let sql = "SELECT SUM(json_get_float(a, 'increase')) AS n FROM (
             SELECT counter_rate(sample, before) AS a FROM samples AS m GROUP BY ts_ms / 60000, series_id)";
    assert_eq!(rows(sql, &tmp.0), [json!({ "n": 20.0 * 4_999.0 })]);
    let mut small = request(sql, &tmp.0);
    small.pace.limits.max_memory_bytes = 16 << 20;
    let error = execute_sql(small).unwrap_err().to_string();
    assert!(error.contains("memory limit"), "{error}");
}
