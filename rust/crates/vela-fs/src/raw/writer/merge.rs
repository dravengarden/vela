//! One publication per slice. Extra passes are unpublished runs.
use super::{Budget, Frame, Manifest, Record, Writer, boundary, fs, invalid, io};
use crate::raw::{block, codec::clb4, fold};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap, hash_map::Entry},
    path::PathBuf,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use vela_core::raw::{Sample, Series};

pub(super) const DAY: u64 = 86_400_000_000_000;
/// Inputs of a merge whatever it takes. If that is too much, it fails.
const FAN_IN: usize = 4;
/// Inputs of a merge if there is the memory. Each more is an open file.
const MAX_FAN_IN: usize = 32;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Job {
    start: u64,
    end: u64,
    level: u8,
}
impl Job {
    fn new(t: u64, width: u64, level: u8) -> Self {
        let start = t / width * width;
        Self {
            start,
            end: start.saturating_add(width - 1),
            level,
        }
    }
    fn includes(self, f: &Frame) -> bool {
        f.min_ns <= self.end
            && f.max_ns >= self.start
            && match self.level {
                1 => f.level <= 1,
                _ => f.level >= 1,
            }
    }
}
impl Manifest {
    pub(super) fn job(&self, now: u64, late: u64, quiet: impl Fn(u64) -> bool) -> Option<Job> {
        let mut seals = BTreeMap::new();
        let mut day = None;
        for f in &self.frames {
            match f.level {
                0 => {
                    let seal = seals
                        .entry(f.min_ns / self.width_ns)
                        .or_insert((0usize, u64::MAX));
                    seal.0 += 1;
                    seal.1 = seal.1.min(f.min_ns);
                }
                1 => {
                    day = Some(day.map_or(f.min_ns, |t: u64| t.min(f.min_ns)));
                }
                _ => {}
            }
        }
        let closed = |t| Job::new(t, DAY, 2).end < now.saturating_sub(late);
        let daily = day
            .filter(|&t| closed(t))
            .map(|t| Job::new(t, DAY, 2))
            .filter(|d| (d.start / self.width_ns..=d.end / self.width_ns).all(&quiet));
        for (part, (n, min)) in seals {
            let quiet = quiet(part);
            let part = Job::new(part * self.width_ns, self.width_ns, 1);
            if let Some(d) = daily
                && d.end < part.start
            {
                return Some(d);
            }
            if n >= 8 || quiet && (part.end < now || closed(min)) {
                return Some(part);
            }
        }
        daily
    }
}

/// What [`Writer::force_compact`] did.
#[derive(Debug, Default, serde::Serialize)]
pub struct Compaction {
    /// Windows and days that were merged.
    pub merged: usize,
    /// Sealed blocks that still wait for a merge.
    pub waiting: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// Why it ended before all was merged. Nothing was removed for it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred: Option<String>,
}

/// The order of series in a block.
type Key = (Arc<str>, Arc<str>, Arc<[u8]>);
fn key(s: &Series, text: Option<&[u8]>) -> io::Result<Key> {
    let text = match text {
        Some(text) => text.into(),
        None => serde_json::to_vec(s)?.into(),
    };
    Ok((s.name.clone(), s.service.clone(), text))
}
/// Rows by series, time and sequence. Equal series share one copy.
pub(super) struct Sorted<'a> {
    rows: &'a [Record],
    /// Places of rows by series.
    order: Vec<u32>,
    next: usize,
    /// The series that are left, from the last, and where the rows of each end.
    series: Vec<(Arc<Series>, Arc<[u8]>, usize)>,
}
impl<'a> Sorted<'a> {
    pub(super) fn new(rows: &'a [Record]) -> io::Result<Self> {
        Self::some(
            rows,
            (0..u32::try_from(rows.len()).map_err(|_| invalid())?).collect(),
        )
    }
    /// Only the rows at `picks`.
    fn some(rows: &'a [Record], mut picks: Vec<u32>) -> io::Result<Self> {
        let mut places = fold::Map::<*const Series, u32>::default();
        // Each copy of a series, and the number of its rows.
        let mut copies: Vec<(Key, &Arc<Series>, usize)> = vec![];
        let mut place_of = Vec::with_capacity(picks.len());
        for &i in &picks {
            let series = &rows[i as usize].sample.series;
            let place = match places.entry(Arc::as_ptr(series)) {
                Entry::Occupied(e) => *e.get(),
                Entry::Vacant(e) => {
                    copies.push((key(series, None)?, series, 0));
                    *e.insert(copies.len() as u32 - 1)
                }
            };
            copies[place as usize].2 += 1;
            place_of.push(place);
        }
        let mut by_key: Vec<usize> = (0..copies.len()).collect();
        by_key.sort_by(|&a, &b| copies[a].0.cmp(&copies[b].0));
        // Where the rows of each copy go.
        let mut starts = vec![0; copies.len()];
        let mut series: Vec<(Arc<Series>, Arc<[u8]>, usize)> = vec![];
        let mut end = 0;
        for place in by_key {
            let (key, copy, count) = &copies[place];
            starts[place] = end;
            end += count;
            match series.last_mut() {
                Some((_, text, last)) if *text == key.2 => *last = end,
                _ => series.push((Arc::clone(copy), Arc::clone(&key.2), end)),
            }
        }
        series.reverse();
        let mut order = vec![0; picks.len()];
        for (i, place) in picks.drain(..).zip(place_of) {
            let start = &mut starts[place as usize];
            order[*start] = i;
            *start += 1;
        }
        let mut sorted = Self {
            rows,
            order,
            next: 0,
            series,
        };
        sorted.sort_series();
        Ok(sorted)
    }
    /// The rows of one series are mostly in order already.
    fn sort_series(&mut self) {
        let Some(&(.., end)) = self.series.last() else {
            return;
        };
        let rows = self.rows;
        let key = |i: &u32| rows[*i as usize].key();
        let order = &mut self.order[self.next..end];
        if !order.is_sorted_by_key(key) {
            order.sort_unstable_by_key(key);
        }
    }
    fn next(&mut self) -> Option<Record> {
        if self.series.last()?.2 == self.next {
            self.series.pop();
            self.sort_series();
        }
        let (series, ..) = self.series.last()?;
        let row = &self.rows[self.order[self.next] as usize];
        self.next += 1;
        Some(Record {
            sequence: row.sequence,
            sample: Sample {
                series: Arc::clone(series),
                value: row.sample.value.clone(),
                ..row.sample
            },
        })
    }
}
impl block::Rows for Sorted<'_> {
    fn append_run(&mut self, chunk: &mut Vec<Record>, room: usize, slice: &block::Slice) {
        let Some((series, _, end)) = self.series.last() else {
            return;
        };
        let stop = (*end).min(self.next + room);
        for &i in &self.order[self.next..stop] {
            let row = &self.rows[i as usize];
            if !slice.range.contains(&row.sample.event_ns)
                || !crate::raw::codec::compatible(&chunk[0].sample.value, &row.sample.value)
            {
                break;
            }
            chunk.push(Record {
                sequence: row.sequence,
                sample: Sample {
                    series: Arc::clone(series),
                    value: row.sample.value.clone(),
                    ..row.sample
                },
            });
            self.next += 1;
        }
    }
    async fn read_row(&mut self, _: &block::Allowance) -> io::Result<Option<Record>> {
        Ok(self.next())
    }
    fn text(&self) -> Option<&[u8]> {
        self.series.last().map(|(_, text, _)| &**text)
    }
}
type HeapEntry = Reverse<(Key, (u64, u64), usize)>;
/// The series of the last row of `input`.
fn last_key(input: &block::Cursor, row: &Record) -> io::Result<Key> {
    key(&row.sample.series, input.text())
}
/// The input that the next rows are from, which is not in the heap.
struct Run {
    input: usize,
    series: Key,
    /// The first row of the same series in another input.
    end: Option<(u64, u64)>,
}
#[derive(Default)]
struct Merge {
    inputs: Vec<block::Cursor>,
    heads: Vec<Option<Record>>,
    heap: BinaryHeap<HeapEntry>,
    run: Option<Run>,
    /// Of the last row.
    text: Option<Arc<[u8]>>,
}
impl Merge {
    async fn push(&mut self, rows: block::Cursor, allowance: &block::Allowance) -> io::Result<()> {
        let i = self.inputs.len();
        self.inputs.push(rows);
        self.heads.push(None);
        if let Some(r) = self.inputs[i].read_row(allowance).await? {
            let series = last_key(&self.inputs[i], &r)?;
            self.heap.push(Reverse((series, r.key(), i)));
            self.heads[i] = Some(r);
        }
        Ok(())
    }
    async fn pop(&mut self, allowance: &block::Allowance) -> io::Result<Option<Record>> {
        let run = if let Some(run) = self.run.take() {
            run
        } else {
            let Some(Reverse((series, _, input))) = self.heap.pop() else {
                return Ok(None);
            };
            let other = self.heap.peek();
            let end = other.and_then(|Reverse((s, k, _))| (s.2 == series.2).then_some(*k));
            self.text = Some(Arc::clone(&series.2));
            Run { input, series, end }
        };
        let i = run.input;
        let head = self.heads[i].take().ok_or_else(invalid)?;
        if let Some(r) = self.inputs[i].read_row(allowance).await? {
            let same = Arc::ptr_eq(&head.sample.series, &r.sample.series);
            if same && run.end.is_none_or(|end| r.key() < end) {
                // The heap would return it next.
                self.run = Some(run);
            } else {
                let series = if same {
                    run.series
                } else {
                    last_key(&self.inputs[i], &r)?
                };
                self.heap.push(Reverse((series, r.key(), i)));
            }
            self.heads[i] = Some(r);
        }
        Ok(Some(head))
    }
}
impl block::Rows for Merge {
    fn append_run(&mut self, chunk: &mut Vec<Record>, room: usize, slice: &block::Slice) {
        let Some(run) = &self.run else {
            return;
        };
        let Some(head) = self.heads[run.input].as_mut() else {
            return;
        };
        let other = self.heap.peek().map(|Reverse((_, key, _))| *key);
        let rows = self.inputs[run.input].buffered();
        // Leave one record in the head. As in pop, its successor must still
        // precede the next input of this series. Leave ties to read_row.
        for _ in 0..room {
            let Some(next) = rows.as_slice().first() else {
                break;
            };
            if run.end.is_some_and(|end| next.key() >= end)
                || Some(head.key()) == other
                || !slice.range.contains(&head.sample.event_ns)
                || !crate::raw::codec::compatible(&chunk[0].sample.value, &head.sample.value)
            {
                break;
            }
            chunk.push(std::mem::replace(head, rows.next().unwrap()));
        }
    }
    async fn read_row(&mut self, allowance: &block::Allowance) -> io::Result<Option<Record>> {
        let Some(head) = self.pop(allowance).await? else {
            return Ok(None);
        };
        while self
            .heap
            .peek()
            .is_some_and(|Reverse((_, k, _))| *k == head.key())
        {
            let copy = self.pop(allowance).await?.ok_or_else(invalid)?;
            if copy.fingerprint()? != head.fingerprint()? {
                return Err(invalid());
            }
        }
        Ok(Some(head))
    }
    fn text(&self) -> Option<&[u8]> {
        self.text.as_deref()
    }
}

// High file ordinals are disjoint from concurrent seals in the same
// generation. Intermediate runs never enter a published manifest.
pub(super) const FIRST_RUN: u64 = 1 << 63;
struct Stage {
    root: PathBuf,
    access: super::EvidenceAccess,
    generation: u64,
    serial: u64,
    memory: usize,
    catalog: usize,
    slice: block::Slice,
}
impl Stage {
    async fn write(&mut self, rows: impl block::Rows, level: u8) -> io::Result<Frame> {
        self.serial += 1;
        block::stream(
            &self.root,
            self.access,
            self.generation,
            self.serial,
            level,
            &self.slice,
            rows,
        )
        .await?
        .ok_or_else(invalid)
    }
    /// The memory to merge `inputs`, roughly.
    fn estimate(&self, inputs: &[Frame]) -> usize {
        inputs
            .iter()
            .map(Self::input_bytes)
            .fold(self.catalog.saturating_add(6 << 20), usize::saturating_add)
    }
    fn input_bytes(f: &Frame) -> usize {
        // A cursor retains a group, a footer decoder and sequence pages.
        let pages = (f.last / 4096 - f.first / 4096 + 1).min(8192).min(f.count);
        // A seal has a small window, and often less than one full group.
        let cursor = if f.level == 0 {
            let rows = (f.count as usize).min(clb4::MAX_CHUNK_ROWS) * size_of::<Record>();
            (block::SEAL_WINDOW + (512 << 10) + rows).saturating_add(2 * f.decoded.min(512 << 10))
        } else {
            2 << 20
        };
        cursor.min(2 << 20) + pages as usize * 640
    }
    async fn merge(&mut self, inputs: &[Frame], job: Job) -> io::Result<Frame> {
        if self.estimate(inputs) > self.memory {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "raw merge workspace limit",
            ));
        }
        self.slice.range = job.start..=job.end;
        let mut merge = Merge::default();
        for f in inputs {
            let file = super::secure::open_regular_file_read(&self.root.join(f.name()))?;
            merge
                .push(block::Cursor::open(file, f)?, &self.slice.allowance)
                .await?;
        }
        let output = self.write(merge, job.level).await?;
        for f in inputs.iter().filter(|f| f.generation == self.generation) {
            fs::remove_file(self.root.join(f.name()))?;
        }
        Ok(output)
    }
    async fn promote(mut self, job: Job, mut inputs: Vec<Frame>) -> io::Result<Vec<Frame>> {
        let mut outputs = Vec::new();
        for f in &inputs {
            // The oldest eligible window cannot have a prefix. Preserve its suffix
            // at the original level.
            if f.min_ns < job.start {
                return Err(invalid());
            }
            if f.max_ns > job.end {
                let suffix = Job {
                    start: job.end + 1,
                    end: u64::MAX,
                    level: f.level,
                };
                let remainder = self.merge(std::slice::from_ref(f), suffix).await?;
                outputs.push(remainder);
            }
        }
        // Merge as few rows as possible before all that is left fits.
        while inputs.len() > FAN_IN
            && (inputs.len() > MAX_FAN_IN || self.estimate(&inputs) > self.memory)
        {
            inputs.sort_by_key(|f| f.count);
            let fit = (FAN_IN..=inputs.len().min(MAX_FAN_IN))
                .take_while(|&n| self.estimate(&inputs[..n]) <= self.memory)
                .last()
                .unwrap_or(FAN_IN);
            let few = fit.min(inputs.len() - fit + 1).max(2);
            let run = self.merge(&inputs[..few], job).await?;
            inputs.splice(..few, [run]);
        }
        let f = self.merge(&inputs, job).await?;
        outputs.push(f);
        Ok(outputs)
    }
}

type Work = std::pin::Pin<Box<dyn Future<Output = io::Result<Vec<Frame>>> + Send>>;
#[derive(Debug)]
pub struct Deferral {
    pub level: u8,
    pub start_ns: u64,
    pub through_ns: u64,
    pub reason: io::ErrorKind,
    pub retry_after_ns: u64,
    space: u64,
    memory: usize,
}

pub(super) struct Promotion {
    job: Job,
    generation: u64,
    inputs: Vec<Frame>,
    slice: Arc<block::Allowance>,
    work: std::panic::AssertUnwindSafe<Work>,
}
impl Promotion {
    fn new(owner: &Writer, job: Job) -> io::Result<Self> {
        let generation = owner.m.generation.checked_add(1).ok_or_else(invalid)?;
        let inputs: Vec<_> = owner
            .m
            .frames
            .iter()
            .filter(|f| job.includes(f))
            .cloned()
            .collect();
        let slice = Arc::new(block::Allowance::default());
        let stage = Stage {
            root: owner.root.clone(),
            access: owner.access,
            generation,
            serial: FIRST_RUN,
            memory: owner.limits.resident_bytes,
            catalog: owner.catalog.bytes(),
            slice: block::Slice::new(slice.clone()),
        };
        // The future owns only unpublished files. Unwinding drops the
        // staging state, leaving the owner to reload CURRENT as usual.
        let work: Work = Box::pin(stage.promote(job, inputs.clone()));
        Ok(Self {
            job,
            generation,
            inputs,
            slice,
            work: std::panic::AssertUnwindSafe(work),
        })
    }
    pub(super) fn owns(&self, name: &str) -> bool {
        if [".block-", ".sequence.", ".dictionary.", ".posting."]
            .iter()
            .any(|stem| name.starts_with(stem))
            && name.strip_suffix(".tmp").is_some()
        {
            return true;
        }
        name.strip_prefix("block-")
            .and_then(|s| s.split_once('-'))
            .is_some_and(|(gen_id, file)| {
                gen_id.parse::<u64>() == Ok(self.generation)
                    && file.parse::<u64>().is_ok_and(|n| n > FIRST_RUN)
            })
    }
}
impl Writer {
    pub(super) fn job(&self, now: u64) -> Option<Job> {
        self.m
            .job(now, self.limits.late_window_ms * 1_000_000, |part| {
                self.quiet(part, now)
            })
    }
    fn waiting(&self) -> impl Iterator<Item = &Frame> {
        self.m.frames.iter().filter(|f| f.level == 0)
    }
    /// Seal what is pending, and merge every sealed block into its window, even
    /// if that is still open or has no other block, and closed days as usual.
    /// Removes no observation: it stops if there is no space.
    pub fn force_compact(&mut self, b: Budget) -> io::Result<Compaction> {
        if self.needs_reload {
            self.reload(b.now_ns)?;
        }
        let mut out = Compaction {
            bytes_before: self.bytes()?,
            ..Compaction::default()
        };
        // Retention is for the owner that runs all the time.
        let b = Budget { cutoff_ns: 0, ..b };
        let reserved = b.cap.div_ceil(16).min(2 << 20);
        let stage = Budget {
            peak: b.peak.min(b.cap).saturating_sub(reserved),
            ..b
        };
        let result = if self.under_pressure(b)? {
            Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "the metric store is at its size limit",
            ))
        } else {
            self.merge_all(b, stage, &mut out)
        };
        match result {
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::StorageFull | io::ErrorKind::OutOfMemory
                ) =>
            {
                out.deferred = Some(e.to_string());
                if !self.needs_reload {
                    self.reclaim()?;
                }
            }
            result => result?,
        }
        out.waiting = self.waiting().count();
        out.bytes_after = self.bytes()?;
        Ok(out)
    }
    fn merge_all(&mut self, b: Budget, stage: Budget, out: &mut Compaction) -> io::Result<()> {
        if self.wal2.is_some() || self.m.active_wal.is_some() {
            self.compact(b)?;
        }
        loop {
            // The oldest first, since a block can reach into later windows.
            let oldest = self.waiting().map(|f| f.min_ns).min();
            let late = self.limits.late_window_ms * 1_000_000;
            let job = oldest
                .map(|t| Job::new(t, self.m.width_ns, 1))
                .or_else(|| self.m.job(b.now_ns, late, |_| true));
            let Some(job) = job else { return Ok(()) };
            let generation = self.m.generation;
            self.deferred = None;
            self.promote(stage, job)?;
            while self.promotion.is_some() {
                self.promote(stage, job)?;
            }
            if self.needs_reload || self.m.generation == generation {
                return Err(invalid());
            }
            out.merged += 1;
        }
    }
    pub const WAL_WORKSPACE: u64 = 32 << 20;
    /// True when another bounded owner slice can advance compaction.
    #[must_use]
    pub fn pending_promotion(&self, now: u64) -> bool {
        self.promotion.is_some() || self.job(now).is_some()
    }
    #[must_use]
    pub fn workspace(&self, now: u64) -> u64 {
        let Some(job) = self.job(now) else {
            return Self::WAL_WORKSPACE;
        };
        self.m
            .frames
            .iter()
            .filter(|f| job.includes(f))
            .fold(Self::WAL_WORKSPACE, |n, f| {
                n.saturating_add((f.decoded as u64).saturating_mul(4))
            })
    }
    pub(super) fn seal(&mut self, b: Budget, over_cap: bool) -> io::Result<()> {
        // Keep `self.wal` intact until the transaction commits, so that a retryable
        // failure (e.g. StorageFull or injected block fault) never loses buffered
        // WAL2 rows.
        let buffered = std::mem::take(&mut self.wal);
        let sealed = self.seal_rows(b, &buffered);
        self.wal = buffered;
        sealed?;
        self.used.set(None);
        boundary("compacted")?;
        self.prune(b, over_cap)
    }
    /// Seal what is committed but not in a block. `buffered` has the same if
    /// nothing failed.
    fn seal_rows(&mut self, b: Budget, buffered: &[Record]) -> io::Result<()> {
        let w = self;
        let mut read: Vec<Record> = Vec::new();
        let mut wal = buffered;
        if let Some(active) = w.m.active_wal.take() {
            let expected_count = w.wal2.as_ref().map_or(0, |w2| w2.count);
            let mem_matches = w.wal2.as_ref().is_some_and(|w2| {
                w2.file_id == active.file
                    && buffered.len() as u64 == expected_count
                    && (expected_count == 0
                        || (buffered.first().map(|r| r.sequence) == Some(w2.base_sequence)
                            && buffered.last().map(|r| r.sequence) == Some(w2.written_high)))
            });
            if !mem_matches {
                let path = w.root.join(active.name());
                let file = super::secure::open_regular_file_read(&path)?;
                let scanned = super::wal2::scan(
                    &file,
                    active.file,
                    active.header_epoch(&w.m.epoch),
                    active.base_sequence,
                    None,
                    None,
                    None,
                    None,
                )?;
                read = scanned.rows;
                wal = &[];
                for loss in scanned.losses {
                    w.m.loss(loss);
                }
                w.m.high = w.m.high.max(scanned.last_seq);
            } else if let Some(w2) = &w.wal2 {
                for loss in &w2.losses {
                    w.m.loss(loss.clone());
                }
                w.m.high = w.m.high.max(w2.written_high);
            }
            w.m.synced_high = Some(w.m.high);
        } else {
            wal = &[];
        }
        if !read.is_empty() {
            wal = &read;
        }
        let mut parts = BTreeMap::<u64, Vec<u32>>::new();
        let width = w.m.width_ns;
        let mut start = 0;
        for rows in wal.chunk_by(|a, b| a.sample.event_ns / width == b.sample.event_ns / width) {
            let end = start + u32::try_from(rows.len()).map_err(|_| invalid())?;
            let part = parts.entry(rows[0].sample.event_ns / width).or_default();
            part.extend(start..end);
            start = end;
        }
        let start_file = w.max_block_file_for_gen(w.m.generation)?;
        for (i, rows) in parts.into_values().enumerate() {
            let file_num = start_file.checked_add(i as u64 + 1).ok_or_else(invalid)?;
            let f = w.seal_partition(b, file_num, Sorted::some(wal, rows)?)?;
            w.m.frames.push(f);
        }
        Ok(())
    }

    pub(super) fn seal_partition(
        &self,
        b: Budget,
        file: u64,
        rows: impl block::Rows,
    ) -> io::Result<Frame> {
        block::write(
            &self.root,
            self.access,
            self.m.generation,
            file,
            0,
            self.space(b)?,
            rows,
        )?
        .ok_or_else(invalid)
    }

    fn space(&self, b: Budget) -> io::Result<u64> {
        Ok(b.peak
            .min(b.cap)
            .saturating_sub(self.bytes()?)
            .saturating_sub(super::encoded_len(&self.m)? as u64 + 768))
    }
    #[must_use]
    pub fn compaction_deferral(&self) -> Option<&Deferral> {
        self.deferred.as_ref()
    }

    pub(super) fn promote(&mut self, b: Budget, job: Job) -> io::Result<()> {
        let job = self.promotion.as_ref().map_or(job, |p| p.job);
        let memory = self
            .limits
            .resident_bytes
            .saturating_sub(self.catalog.bytes());
        if let Some(d) = &self.deferred
            && (d.level, d.start_ns, d.through_ns) == (job.level, job.start, job.end)
            && b.now_ns < d.retry_after_ns
            && match d.reason {
                io::ErrorKind::StorageFull => self.space(b)? <= d.space,
                io::ErrorKind::OutOfMemory => memory <= d.memory,
                _ => false,
            }
        {
            return Ok(());
        }
        self.deferred = None;
        // This writes files at any time.
        self.used.set(None);
        let result = self.advance(b, job);
        self.used.set(None);
        if let Err(e) = &result
            && !self.needs_reload
            && matches!(
                e.kind(),
                io::ErrorKind::StorageFull | io::ErrorKind::OutOfMemory
            )
        {
            self.deferred = Some(Deferral {
                level: job.level,
                start_ns: job.start,
                through_ns: job.end,
                reason: e.kind(),
                retry_after_ns: b.now_ns.saturating_add(60_000_000_000),
                space: self.space(b)?,
                memory,
            });
        }
        result
    }
    fn advance(&mut self, b: Budget, job: Job) -> io::Result<()> {
        let mut active = match self.promotion.take() {
            Some(work) => work,
            None => Promotion::new(self, job)?,
        };
        // Only the owner polls. A WAL commit can change the generation
        // between polls. Rebase on it only while all pinned inputs survive.
        if !active
            .inputs
            .iter()
            .all(|input| self.m.frames.contains(input))
        {
            drop(active);
            return self.reclaim();
        }
        active.slice.start(self.space(b)?);
        let mut cx = Context::from_waker(Waker::noop());
        let outputs = match active.work.0.as_mut().poll(&mut cx) {
            Poll::Pending => {
                self.promotion = Some(active);
                return Ok(());
            }
            Poll::Ready(Err(error)) => {
                drop(active);
                self.reclaim()?;
                return Err(error);
            }
            Poll::Ready(Ok(outputs)) => outputs,
        };
        let inputs = active.inputs;
        let result = self.transaction(b, |w| {
            w.m.frames.retain(|f| !inputs.contains(f));
            w.m.frames.extend(outputs);
            boundary("compacted")?;
            w.prune(b, false)
        });
        match result {
            Ok(()) => Ok(()),
            Err(super::WriteError::Retryable(e)) => {
                if !self.needs_reload {
                    self.reclaim()?;
                }
                Err(e)
            }
            Err(super::WriteError::Visible(e)) => Err(e),
        }
    }
}
impl Writer {
    // Overlapping publications are exceptional. Validate identical
    // copies in bounded passes before reclaiming any part of their union.
    pub(super) fn unique(&self, removed: &[Frame]) -> io::Result<(u64, u64, u64)> {
        let (mut total, mut lost, mut through) = (0, 0, 0);
        let mut low = 1;
        loop {
            let mut page = BTreeMap::new();
            let mut next = None;
            for (frames, kept) in [(&self.m.frames[..], true), (removed, false)] {
                for f in frames {
                    if f.last < low || next.is_some_and(|n| f.first >= n) {
                        continue;
                    }
                    for r in f.rows(&self.root)? {
                        let row = r?;
                        if row.sequence < low || next.is_some_and(|n| row.sequence >= n) {
                            continue;
                        }
                        let fingerprint = row.fingerprint()?;
                        let entry = page.entry(row.sequence).or_insert((
                            fingerprint,
                            row.sample.event_ns,
                            kept,
                        ));
                        if entry.0 != fingerprint {
                            return Err(invalid());
                        }
                        if page.len() > 8192 {
                            next = Some(page.pop_last().unwrap().0);
                        }
                    }
                }
            }
            total += page.len() as u64;
            for (_, t, kept) in page.into_values() {
                if !kept {
                    lost += 1;
                    through = through.max(t);
                }
            }
            let Some(n) = next else { break };
            low = n;
        }
        Ok((total, lost, through))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raw::{
        EvidenceAccess,
        tests::{Temp, point},
    };
    use vela_core::raw::SampleValue;

    #[test]
    fn sealed_and_merged_runs_match_individually_sorted_rows() {
        let temp = Temp::new();
        let access = EvidenceAccess::Private;
        let mut seed = 19_u64;
        let mut random = |n| {
            seed = crate::col::fuse::splitmix64(seed);
            seed % n
        };
        let mut frames = vec![];
        let mut expected = vec![];
        let mut sequence = 0_u64;
        let mut clock = 10;
        for file in 1..=4 {
            let mut rows = vec![];
            clock -= random(10);
            for _ in 0..6000 {
                sequence += 1;
                clock += random(3);
                let mut sample = point(clock);
                let s = Arc::make_mut(&mut sample.series);
                s.name = format!("m{}", random(3)).into();
                sample.value = if random(50) == 0 {
                    SampleValue::Double((random(100) as f64).to_bits())
                } else {
                    SampleValue::Int(sequence.cast_signed())
                };
                rows.push(Record { sequence, sample });
            }
            rows.reverse();
            let frame = block::write(
                &temp.0,
                access,
                1,
                file,
                0,
                64 << 20,
                Sorted::new(&rows).unwrap(),
            )
            .unwrap()
            .unwrap();
            frames.push(frame);
            expected.extend(rows);
        }
        let allowance = Arc::new(block::Allowance::default());
        let mut stage = Stage {
            root: temp.0.clone(),
            access,
            generation: 2,
            serial: 0,
            memory: 128 << 20,
            catalog: 0,
            slice: block::Slice::new(Arc::clone(&allowance)),
        };
        let job = Job {
            start: 87,
            end: clock - 500,
            level: 1,
        };
        let mut task = std::pin::pin!(stage.merge(&frames, job));
        let merged = loop {
            allowance.start(64 << 20);
            if let Poll::Ready(f) = task.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
                break f.unwrap();
            }
        };
        expected.retain(|r| (job.start..=job.end).contains(&r.sample.event_ns));
        expected.sort_unstable_by(|a, b| {
            a.sample
                .series
                .name
                .cmp(&b.sample.series.name)
                .then(a.key().cmp(&b.key()))
        });
        let actual: Vec<_> = merged.rows(&temp.0).unwrap().map(Result::unwrap).collect();
        assert_eq!(actual.len(), expected.len());
        for (a, b) in actual.iter().zip(expected) {
            assert_eq!(a.sequence, b.sequence);
            assert_eq!(a.sample, b.sample);
        }
    }
}
