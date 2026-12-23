//! Splits a scan, so that several threads can read one stream: by time, as the
//! index of the store finds the blocks of a range.

use super::times::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;
use vela_compute::{Budget, Pacer};

/// Stored text that is worth a unit of its own.
const UNIT_BYTES: u64 = if cfg!(test) { 32 << 10 } else { 8 << 20 };
/// More of them than threads, so that all threads end at about the same time.
const PER_THREAD: usize = 4;

/// A part of one stream that is read on its own.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Unit {
    pub(super) dir: PathBuf,
    pub(super) range: Range,
    /// Without other units, the scan would not know the state of the stream.
    pub(super) required: bool,
    /// The stream had no `vela.key` when it was split. Units look at the store
    /// one after the other, and could disagree on the latest record of a key.
    pub(super) unkeyed: bool,
}

/// The units of these streams, for `threads` that each take every so many.
pub(super) fn split(dirs: &[PathBuf], range: Range, threads: usize) -> Vec<Unit> {
    let mut whole = Vec::new();
    let mut parts = Vec::new();
    for dir in dirs {
        let starts = starts(dir, range, threads * PER_THREAD).unwrap_or_default();
        let unit = |from, to, required| Unit {
            dir: dir.clone(),
            range: Range { from, to },
            required,
            unkeyed: !starts.is_empty(),
        };
        if starts.is_empty() {
            whole.push(unit(range.from, range.to, true));
            continue;
        }
        let froms = std::iter::once(range.from).chain(starts.iter().copied());
        let ends = starts.iter().map(|start| start - 1).chain([range.to]);
        let bounds = froms.zip(ends);
        parts.extend(bounds.map(|(from, to)| unit(from, to, to == range.to)));
    }
    // The newest and the oldest first: then `ORDER BY ts_ms LIMIT` in either
    // direction soon knows that it needs none of the others.
    parts.sort_by_key(|unit| unit.range.from);
    let mut parts = std::collections::VecDeque::from(parts);
    while let Some(newest) = parts.pop_back() {
        whole.push(newest);
        whole.extend(parts.pop_front());
    }
    whole
}

/// The times at which to split a stream into at most `most` units of about the
/// same size. Nothing if it is not worth it or could change the answer.
fn starts(dir: &Path, range: Range, most: usize) -> Option<Vec<u64>> {
    const POINTS: u64 = 8;
    if most <= 1 {
        return None;
    }
    let listing = vela_fs::list_dir(dir).ok()?;
    // Every unit has to read the active files.
    let actives = listing.actives.iter();
    let active: u64 = actives
        .filter_map(|path| Some(path.metadata().ok()?.len()))
        .sum();
    let mut points = Vec::new();
    for (_, meta) in &listing.segments {
        let (from, to) = (meta.min_ts_ms, meta.max_ts_ms.max(meta.min_ts_ms));
        for n in 0..POINTS {
            let at = from + (to - from) / POINTS * n;
            if (range.from..=range.to).contains(&at) {
                points.push((at, meta.raw_bytes / POINTS));
            }
        }
    }
    let sealed: u64 = points.iter().map(|point| point.1).sum();
    let units = (sealed / UNIT_BYTES.max(4 * active)).min(most as u64);
    if units <= 1 || !is_unkeyed(dir) {
        return None;
    }
    points.sort_unstable();
    let mut starts = Vec::new();
    let mut before = 0;
    for (at, bytes) in points {
        let next = sealed / units * (starts.len() as u64 + 1);
        if before >= next && at > starts.last().copied().unwrap_or(range.from) {
            starts.push(at);
        }
        before += bytes;
    }
    Some(starts)
}

/// Whether no record of the stream has a `vela.key`. Gives up soon, as finding
/// the latest record of each key means to read all of them.
fn is_unkeyed(dir: &Path) -> bool {
    let budget = Budget {
        profile: "interactive".into(),
        max_threads: 1,
        max_cpu_ratio: 1.,
        max_read_bytes_per_sec: 0,
        max_memory_bytes: 1 << 16,
        max_wall_ms: Some(200),
    };
    let keys = vela_fs::keys::resolve_stream_keys(dir, None, &Pacer::new(budget, true));
    keys.is_ok_and(|keys| keys.is_unkeyed())
}

/// Bounds the threads that read at the same time, over all scans of a query.
pub(super) struct Gate {
    free: Mutex<usize>,
    changed: Condvar,
}

/// A place among the readers, for as long as this exists.
pub(super) struct Place(Arc<Gate>);

impl Gate {
    pub(super) fn new(places: usize) -> Arc<Self> {
        Arc::new(Self {
            free: Mutex::new(places.max(1)),
            changed: Condvar::new(),
        })
    }

    /// Waits for a place, unless `stop` is true.
    pub(super) fn enter(self: &Arc<Self>, stop: impl Fn() -> bool) -> Option<Place> {
        const LOOK: Duration = Duration::from_millis(50);
        let mut free = self.free.lock().unwrap_or_else(PoisonError::into_inner);
        while *free == 0 {
            if stop() {
                return None;
            }
            let woken = self.changed.wait_timeout(free, LOOK);
            free = woken.unwrap_or_else(PoisonError::into_inner).0;
        }
        *free -= 1;
        drop(free);
        Some(Place(Arc::clone(self)))
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        *self.0.free.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        self.0.changed.notify_one();
    }
}
