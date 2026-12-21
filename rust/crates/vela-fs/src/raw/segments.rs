//! Records of a query by series instead of by time. Every block has the records
//! of one series together, so that nothing has to be sorted as a rule.
use super::{
    Frame, IO_BYTES, Record, block::Part, fold::Map, io, read_plan::Read, selector::Filter,
};
use std::{
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use vela_compute::{
    Pacer,
    metric::{Distributions, Identity, Numbers, Reading, SAMPLE_BYTES, SeriesData, identity},
    pool::{Speed, with_pool},
};
use vela_core::raw::{SampleValue, Series};

/// Lists of records. Each list has one series and is not empty.
#[derive(Default)]
pub(super) struct Segments(Vec<Part>);
impl Part {
    fn len(&self) -> usize {
        match self {
            Self::Rows(rows) => rows.len(),
            Self::Numbers { numbers, .. } => numbers.len(),
            Self::Distributions { distributions, .. } => distributions.len(),
        }
    }
    fn series(&self) -> &Arc<Series> {
        match self {
            Self::Rows(rows) => &rows[0].sample.series,
            Self::Numbers { numbers, .. } => &numbers.series,
            Self::Distributions { distributions, .. } => &distributions.series,
        }
    }
    /// The keys of the first and the last record.
    fn ends(&self) -> [(u64, u64); 2] {
        match self {
            Self::Rows(rows) => [rows[0].key(), rows[rows.len() - 1].key()],
            Self::Numbers {
                sequences,
                numbers: Numbers { at_ns, .. },
            }
            | Self::Distributions {
                sequences,
                distributions: Distributions { at_ns, .. },
            } => [
                (at_ns[0], sequences[0]),
                (at_ns[at_ns.len() - 1], sequences[1]),
            ],
        }
    }
}
impl Segments {
    pub fn clear(&mut self) {
        self.0.clear();
    }
    pub fn add(&mut self, mut other: Segments) {
        if self.0.is_empty() {
            *self = other;
        } else {
            self.0.append(&mut other.0);
        }
    }
    pub fn add_rows(&mut self, rows: Vec<Record>) {
        let same = |a: &Record, b: &Record| Arc::ptr_eq(&a.sample.series, &b.sample.series);
        if rows.is_empty() {
        } else if rows.iter().all(|r| same(r, &rows[0])) {
            self.0.push(Part::Rows(rows));
        } else {
            // Requests have one or a few records of each series.
            let mut places = Map::default();
            let mut lists: Vec<Vec<Record>> = vec![];
            for row in rows {
                let place = *places
                    .entry(Arc::as_ptr(&row.sample.series).addr())
                    .or_insert(lists.len());
                if place == lists.len() {
                    lists.push(vec![]);
                }
                lists[place].push(row);
            }
            self.0.extend(lists.into_iter().map(Part::Rows));
        }
    }
    /// Look for repetitions of the same ordered dictionary in time order.
    /// The first run needs the full comparison. The read plan has already
    /// shared equal series across frames, so later runs can compare pointers.
    fn aligned_width(&self) -> Option<usize> {
        let first = self.0.first()?.series();
        let mut previous: Option<(Arc<Identity>, &Series)> = None;
        for (i, part) in self.0.iter().enumerate() {
            let Part::Numbers { numbers, .. } = part else {
                return None;
            };
            let series = &numbers.series;
            if i > 0 && Arc::ptr_eq(series, first) {
                return (self.0.len().is_multiple_of(i)
                    && self.0.iter().zip(&self.0[i..]).all(|(a, b)| {
                        matches!(b, Part::Numbers { .. })
                            && Arc::ptr_eq(a.series(), b.series())
                            && a.ends()[1] < b.ends()[0]
                    }))
                .then_some(i);
            }
            let key = identity(series);
            if let Some((last, before)) = previous
                && last.json(before) >= key.json(series)
            {
                return None;
            }
            previous = Some((key, series));
        }
        Some(self.0.len())
    }

    /// Join a range of dictionary positions at a time. The pool delivers
    /// them in order, without sorting or allocating a list per series.
    fn aligned(&mut self, width: usize, threads: usize) -> Vec<SeriesData> {
        static JOIN: Speed = Speed::new(16_000);
        let join_range = |(): &mut (), mut runs: Vec<&mut [Part]>| {
            (0..runs[0].len())
                .map(|i| {
                    let len = runs.iter().map(|run| run[i].len()).sum();
                    let mut all = Numbers::new(Arc::clone(runs[0][i].series()), len);
                    // Release both source columns as we go. Keeping them until
                    // the end doubles the live samples on long range reads.
                    for run in &mut runs {
                        let Part::Numbers { numbers, .. } =
                            std::mem::replace(&mut run[i], Part::Rows(vec![]))
                        else {
                            unreachable!()
                        };
                        all.extend(&numbers);
                    }
                    SeriesData::Numbers(all)
                })
                .collect::<Vec<_>>()
        };
        let mut runs: Vec<_> = self.0.chunks_mut(width).collect();
        let workers = threads.min(width);
        if workers <= 1 {
            return join_range(&mut (), runs);
        }
        let mut out = Vec::with_capacity(width);
        let batch = width.div_ceil(2 * workers);
        with_pool(
            workers,
            2 * workers,
            &JOIN,
            || (),
            join_range,
            |pool| {
                let mut accept = |part: Vec<SeriesData>| {
                    out.extend(part);
                    ControlFlow::Continue(())
                };
                while !runs[0].is_empty() {
                    let n = batch.min(runs[0].len());
                    let weight = runs[0][..n].iter().map(Part::len).sum::<usize>() * runs.len();
                    let slices = runs
                        .iter_mut()
                        .map(|run| run.split_off_mut(..n).unwrap())
                        .collect();
                    let _ = pool.push(weight as u64, slices, &mut accept);
                }
                let _ = pool.finish(&mut accept);
            },
        );
        out
    }

    /// One ordered list for each series. The order of the lists depends on
    /// the series only and not on the blocks.
    pub fn series(mut self, threads: usize) -> Vec<SeriesData> {
        if let Some(width) = self.aligned_width() {
            if width != self.0.len() {
                return self.aligned(width, threads);
            }
            return self
                .0
                .into_iter()
                .map(|part| match part {
                    Part::Numbers { numbers, .. } => SeriesData::Numbers(numbers),
                    _ => unreachable!("checked above"),
                })
                .collect();
        }
        self.general()
    }

    fn general(self) -> Vec<SeriesData> {
        let mut places = Map::default();
        let mut shared: Vec<Vec<(usize, Part)>> = vec![];
        for (order, part) in self.0.into_iter().enumerate() {
            let place = *places
                .entry(Arc::as_ptr(part.series()).addr())
                .or_insert(shared.len());
            if place == shared.len() {
                shared.push(vec![]);
            }
            shared[place].push((order, part));
        }
        let mut named: Vec<_> = shared
            .into_iter()
            .map(|parts| (identity(parts[0].1.series()), parts))
            .collect();
        named.sort_by(|a, b| name(a).cmp(name(b)));
        // Equal series of two blocks are not always shared.
        let mut series: Vec<Named> = Vec::with_capacity(named.len());
        for mut next in named {
            match series.last_mut() {
                Some(last) if name(last) == name(&next) => {
                    last.1.append(&mut next.1);
                    last.1.sort_unstable_by_key(|(order, _)| *order);
                }
                _ => series.push(next),
            }
        }
        let parts = |all: Vec<(usize, Part)>| all.into_iter().map(|(_, part)| part).collect();
        series.into_iter().map(|all| join(parts(all.1))).collect()
    }
}
/// The parts of a series, with their places.
type Named = (Arc<Identity>, Vec<(usize, Part)>);
fn name((identity, parts): &Named) -> &[u8] {
    identity.json(parts[0].1.series())
}
/// All records of one series, in order. Parts are in the order of their frames
/// and of their places in them. Of two records at the same time, the one in the
/// later part has the later sequence: blocks are in order, and frames that share
/// a range of sequences were read into a single part.
fn join(mut parts: Vec<Part>) -> SeriesData {
    for part in &mut parts {
        if let Part::Rows(rows) = part
            && !rows.is_sorted_by_key(Record::key)
        {
            rows.sort_unstable_by_key(Record::key);
        }
    }
    if let [Part::Numbers { .. }] = parts.as_slice()
        && let Some(Part::Numbers { numbers, .. }) = parts.pop()
    {
        return SeriesData::Numbers(numbers);
    }
    let mut ends: Vec<_> = parts.iter().map(Part::ends).collect();
    ends.sort_unstable();
    let ordered = ends.windows(2).all(|p| p[0][1] < p[1][0]);
    if ordered {
        parts.sort_by_key(|p| p.ends()[0]);
    }
    let series = Arc::clone(parts[0].series());
    let len = parts.iter().map(Part::len).sum();
    if !Numbers::fit(&series) {
        if let Some(mut all) = distributions(&parts, len) {
            if !ordered {
                all.sort();
            }
            return SeriesData::Distributions(all);
        }
        let mut all = Vec::with_capacity(len);
        for part in parts {
            match part {
                Part::Rows(rows) => all.extend(rows.into_iter().map(|r| r.sample)),
                Part::Distributions { distributions, .. } => all.extend(distributions.samples()),
                Part::Numbers { .. } => unreachable!("the series decides"),
            }
        }
        if !ordered {
            all.sort_by_key(|s| s.event_ns);
        }
        return SeriesData::Samples(all);
    }
    let mut all = Numbers::new(series, len);
    for part in parts {
        match part {
            Part::Numbers { numbers, .. } => all.extend(&numbers),
            Part::Rows(rows) => {
                for Record { sample, .. } in rows {
                    // A valid sample of such a series has no distribution.
                    let value = Reading::of(&sample.value).unwrap_or(Reading::Stale);
                    all.push(sample.event_ns, sample.start_ns, value);
                }
            }
            Part::Distributions { .. } => unreachable!("the series decides"),
        }
    }
    if !ordered {
        all.sort();
    }
    SeriesData::Numbers(all)
}

/// The histograms of all parts, if they fit together.
fn distributions(parts: &[Part], len: usize) -> Option<Distributions> {
    let explicit = |r: &Record| match &r.sample.value {
        SampleValue::Explicit(h) => Some((h.bounds.as_slice().into(), h.bucket_counts.len())),
        _ => None,
    };
    let (bounds, width) = match &parts[0] {
        Part::Rows(rows) => explicit(&rows[0])?,
        Part::Distributions { distributions, .. } => {
            (Arc::clone(&distributions.bounds), distributions.width)
        }
        Part::Numbers { .. } => return None,
    };
    let mut all = Distributions::new(Arc::clone(parts[0].series()), bounds, width, len);
    for part in parts {
        match part {
            Part::Rows(rows) => {
                for Record { sample, .. } in rows {
                    match &sample.value {
                        SampleValue::Explicit(h) if all.fits(&h.bounds, h.bucket_counts.len()) => {
                            all.push(sample.event_ns, sample.start_ns, h);
                        }
                        _ => return None,
                    }
                }
            }
            Part::Distributions { distributions, .. }
                if all.fits(&distributions.bounds, distributions.width) =>
            {
                all.extend(distributions);
            }
            _ => return None,
        }
    }
    Some(all)
}

/// The selected records of a frame. Reading it has checked that it has as many
/// records as the manifest says.
type Rows = io::Result<Segments>;

/// Every thread that reads has the memory of a group and of a dictionary.
pub(super) fn threads(limits: &vela_compute::Budget) -> usize {
    limits
        .max_threads
        .min(limits.max_memory_bytes / (8 << 20))
        .max(1)
}
/// For records.
static SPEED: Speed = Speed::new(25_000);
/// What a record takes in memory, in samples that have a number.
pub(super) fn weight(r: &Record) -> u64 {
    let buckets = match &r.sample.value {
        SampleValue::Explicit(h) => h.bucket_counts.len() + h.bounds.len(),
        SampleValue::Exponential(h) => {
            h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
        }
        _ => return 1,
    };
    buckets_weight(buckets)
}
fn buckets_weight(buckets: usize) -> u64 {
    1 + (buckets as u64 * 8 + 128).div_ceil(SAMPLE_BYTES)
}

/// Read frames that share no sequences, with several threads if the limits
/// permit it. `accept` gets them in order, or nothing when the budget is spent
/// or the records in `live` weigh more than the limit.
pub(super) fn read(
    units: Vec<(Read, &Frame)>,
    (from, to): (u64, u64),
    filter: Option<&Filter>,
    pace: &Pacer,
    (live, limit): (&AtomicU64, u64),
    mut accept: impl FnMut(&Frame, Option<Rows>) -> ControlFlow<()>,
) {
    let one = |(), (mut read, f): (Read, &Frame)| {
        let before = IO_BYTES.get();
        let frame_bytes = read.bounds.frame_bytes;
        if !read.broken && read.bounds.samples == 0 {
            return Some((Ok(Segments::default()), 0));
        }
        if !pace.batch(frame_bytes as usize) {
            return None;
        }
        let mut out = Segments::default();
        let result = (|| {
            for part in read.parts(f, from, to)? {
                let mut part = part?;
                if let Part::Rows(rows) = &mut part {
                    // Neighbours mostly have the same series.
                    let mut last: Option<(Arc<Series>, bool)> = None;
                    rows.retain(|row| {
                        if !(from..=to).contains(&row.sample.event_ns) {
                            return false;
                        }
                        let Some(filter) = filter else {
                            return true;
                        };
                        let series = &row.sample.series;
                        match &last {
                            Some((known, keep)) if Arc::ptr_eq(known, series) => *keep,
                            _ => {
                                let keep = filter.matches(series);
                                last = Some((Arc::clone(series), keep));
                                keep
                            }
                        }
                    });
                }
                let weight = match &part {
                    Part::Rows(rows) => rows.iter().map(weight).sum(),
                    Part::Numbers { numbers, .. } => numbers.len() as u64,
                    Part::Distributions {
                        distributions: d, ..
                    } => d.len() as u64 * buckets_weight(d.width + d.bounds.len()),
                };
                if live.fetch_add(weight, Ordering::Relaxed) + weight > limit {
                    return Ok(false);
                }
                match part {
                    Part::Rows(rows) => out.add_rows(rows),
                    columns => out.0.push(columns),
                }
            }
            Ok(true)
        })();
        if matches!(result, Ok(false)) {
            return None;
        }
        let bytes = IO_BYTES.get() - before;
        let extra = bytes.saturating_sub(frame_bytes);
        pace.batch(extra as usize)
            .then(|| (result.map(|_| out), bytes))
    };
    let max_threads = threads(&pace.limits);
    let mut work: Vec<(usize, usize, Read, &Frame)> = Vec::with_capacity(units.len());
    for (frame_idx, (read, f)) in units.into_iter().enumerate() {
        let shards = if max_threads > 1 {
            read.split_for_parallel(from, to, max_threads)
        } else {
            vec![read]
        };
        let n_shards = shards.len();
        for shard in shards {
            work.push((frame_idx, n_shards, shard, f));
        }
    }
    let meta: Vec<(usize, usize, &Frame)> =
        work.iter().map(|(fi, ns, _, f)| (*fi, *ns, *f)).collect();
    let mut meta = meta.into_iter();
    let pool_threads = max_threads.min(work.len().max(1));
    let mut cur_frame: Option<(usize, usize, usize, Option<io::Result<Segments>>)> = None;
    with_pool(
        pool_threads,
        work.len(),
        &SPEED,
        || (),
        |(), (_, _, read, f)| {
            let before = IO_BYTES.get();
            let result = one((), (read, f));
            IO_BYTES.set(before);
            result
        },
        |pool| {
            let mut accept_shard = |unit: Option<(Rows, u64)>| {
                let (fi, n_shards, f) = meta.next().expect("one result for each shard");
                let shard_rows = unit.map(|(rows, bytes)| {
                    super::account_read(bytes as usize);
                    rows
                });
                if n_shards == 1 {
                    return accept(f, shard_rows);
                }
                let (_, _, seen, acc) =
                    cur_frame.get_or_insert((fi, n_shards, 0, Some(Ok(Segments::default()))));
                *seen += 1;
                match shard_rows {
                    None => *acc = None,
                    Some(Err(e)) => {
                        if matches!(acc, Some(Ok(_))) {
                            *acc = Some(Err(e));
                        }
                    }
                    Some(Ok(rows)) => {
                        if let Some(Ok(merged)) = acc {
                            merged.add(rows);
                        }
                    }
                }
                if *seen == n_shards {
                    let (_, _, _, merged) = cur_frame.take().unwrap();
                    accept(f, merged)
                } else {
                    ControlFlow::Continue(())
                }
            };
            for item in work {
                let records = item.2.bounds.samples;
                if pool.push(records, item, &mut accept_shard).is_break() {
                    return;
                }
            }
            let _ = pool.finish(&mut accept_shard);
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_columns_with_a_shared_row_tail_use_general() {
        let series = ["a", "b"].map(|name| {
            let mut s = crate::raw::tests::point(10).series;
            Arc::make_mut(&mut s).name = name.into();
            s
        });
        let input = || {
            let mut parts = vec![];
            for at in [10, 20, 30] {
                for s in &series {
                    let sequence = parts.len() as u64 + 1;
                    if at == 30 {
                        let mut sample = crate::raw::tests::point(at);
                        sample.series = s.clone();
                        parts.push(Part::Rows(vec![Record { sequence, sample }]));
                    } else {
                        let mut numbers = Numbers::new(s.clone(), 1);
                        numbers.push(at, 0, Reading::Double((at as f64).to_bits()));
                        parts.push(Part::Numbers {
                            sequences: [sequence; 2],
                            numbers,
                        });
                    }
                }
            }
            Segments(parts)
        };
        let columns = |data: Vec<SeriesData>| {
            data.into_iter()
                .map(|row| {
                    let SeriesData::Numbers(n) = row else {
                        panic!("expected numbers")
                    };
                    let starts: Vec<_> = (0..n.len()).map(|i| n.start_ns.at(i)).collect();
                    (n.series, n.at_ns, starts, n.values)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(input().aligned_width(), None);
        let expected = columns(input().general());
        assert_eq!(expected.len(), 2);
        for threads in [1, 4] {
            assert_eq!(columns(input().series(threads)), expected);
        }
    }

    #[test]
    fn aligned_columns_match_the_general_join() {
        for workers in [1, 4] {
            let mut seed = 139_u64;
            let mut random = || {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                seed >> 32
            };
            for width in [1, 50, 501, 5000] {
                let series: Vec<_> = (0..width)
                    .map(|i| {
                        let mut series = crate::raw::tests::point(1).series;
                        let s = Arc::make_mut(&mut series);
                        s.service = format!("s{:02}", i * 7 / width).into();
                        s.name = format!("metric{i:05}").into();
                        for j in 0..random() % 9 {
                            s.labels.insert(format!("key{j}"), random().into());
                        }
                        series
                    })
                    .collect();
                let mut parts = Segments::default();
                let mut plain = Segments::default();
                let mut seq = 0_u64;
                for block in 0..3 {
                    for s in &series {
                        let mut numbers = Numbers::new(Arc::clone(s), 0);
                        let mut rows = vec![];
                        let mut at = block * 1000;
                        let first = seq + 1;
                        for _ in 0..=random() % 16 {
                            seq += 1;
                            at += random() % 11;
                            let mut sample = crate::raw::tests::point(at);
                            sample.series = Arc::clone(s);
                            sample.event_ns = at;
                            sample.start_ns = random() % 3;
                            sample.value = SampleValue::Int(seq.cast_signed());
                            numbers.push(at, sample.start_ns, Reading::Int(seq.cast_signed()));
                            rows.push(Record {
                                sequence: seq,
                                sample,
                            });
                        }
                        parts.0.push(Part::Numbers {
                            sequences: [first, seq],
                            numbers,
                        });
                        plain.add_rows(rows);
                    }
                }
                assert_eq!(parts.aligned_width(), Some(width));
                let expected = plain.general();
                let joined = parts.series(workers);
                assert_eq!(joined.len(), expected.len());
                for (actual, reference) in joined.iter().zip(&expected) {
                    let (SeriesData::Numbers(a), SeriesData::Numbers(b)) = (actual, reference)
                    else {
                        panic!()
                    };
                    assert_eq!(a.series, b.series);
                    assert_eq!(a.values, b.values);
                    assert_eq!(a.at_ns, b.at_ns);
                    for i in 0..a.len() {
                        assert_eq!(a.start_ns.at(i), b.start_ns.at(i));
                    }
                }
            }
        }
    }

    #[test]
    fn repeated_columns_with_overlapping_times_are_sorted() {
        let series: Vec<_> = ["a", "b"]
            .iter()
            .map(|name| {
                let mut series = crate::raw::tests::point(1).series;
                Arc::make_mut(&mut series).name = (*name).into();
                series
            })
            .collect();
        // The second block has late samples of one series.
        let blocks = [[[10, 30], [10, 30]], [[40, 50], [20, 50]]];
        let mut parts = vec![];
        for (block, times) in blocks.iter().enumerate() {
            for (s, times) in series.iter().zip(times) {
                let mut numbers = Numbers::new(Arc::clone(s), 2);
                for &at in times {
                    numbers.push(at, 0, Reading::Int(at.cast_signed()));
                }
                let first = block as u64 * 10 + 1;
                parts.push(Part::Numbers {
                    sequences: [first, first + 1],
                    numbers,
                });
            }
        }
        let parts = Segments(parts);
        assert_eq!(parts.aligned_width(), None);
        let times: Vec<_> = parts
            .series(4)
            .into_iter()
            .map(|data| match data {
                SeriesData::Numbers(n) => n.at_ns,
                _ => panic!("expected numbers"),
            })
            .collect();
        assert_eq!(times, [[10, 30, 40, 50], [10, 20, 30, 50]]);
    }

    #[test]
    fn ordered_columns_require_distinct_names_even_with_separate_pointers() {
        let column = |name: &str, at| {
            let mut series = crate::raw::tests::point(at).series;
            Arc::make_mut(&mut series).name = name.into();
            let mut numbers = Numbers::new(series, 1);
            numbers.push(at, 0, Reading::Int(1));
            Part::Numbers {
                sequences: [at, at],
                numbers,
            }
        };
        let ordered = Segments(vec![column("a", 1), column("b", 2)]);
        assert!(ordered.aligned_width().is_some());
        assert_eq!(ordered.series(1).len(), 2);
        let duplicates = Segments(vec![column("a", 2), column("a", 1)]);
        assert!(duplicates.aligned_width().is_none());
        let joined = duplicates.series(1);
        let [SeriesData::Numbers(n)] = &joined[..] else {
            panic!("expected joined numbers");
        };
        assert_eq!(n.at_ns, [1, 2]);
        assert!(
            Segments(vec![column("b", 1), column("a", 2)])
                .aligned_width()
                .is_none()
        );
    }

    #[test]
    fn series_are_complete_and_in_order_for_any_blocks() {
        let row = |name: &str, at: u64, sequence: u64| {
            let mut sample = crate::raw::tests::point(at);
            Arc::make_mut(&mut sample.series).name = name.into();
            Record { sequence, sample }
        };
        let rows = [
            ("b", 5, 1),
            ("b", 7, 2),
            ("a", 1, 3),
            ("b", 5, 4),
            ("b", 5, 5),
            ("a", 9, 6),
            ("a", 2, 7),
        ];
        let names = |series: Vec<SeriesData>| -> Vec<Vec<(String, u64)>> {
            series
                .iter()
                .map(|s| match s {
                    SeriesData::Numbers(n) => {
                        let name = n.series.name.to_string();
                        n.at_ns.iter().map(|at| (name.clone(), *at)).collect()
                    }
                    _ => panic!("numbers"),
                })
                .collect()
        };
        let expected = vec![
            vec![("a".into(), 1), ("a".into(), 2), ("a".into(), 9)],
            vec![
                ("b".into(), 5),
                ("b".into(), 5),
                ("b".into(), 5),
                ("b".into(), 7),
            ],
        ];
        for size in 1..=rows.len() {
            let mut all = Segments::default();
            for block in rows.chunks(size) {
                let mut one = Segments::default();
                one.add_rows(block.iter().map(|&(n, at, s)| row(n, at, s)).collect());
                all.add(one);
            }
            assert_eq!(names(all.series(1)), expected);
        }
    }
}
