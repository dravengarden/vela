//! `keys/` of a stream, which its owner keeps up to date and readers use.
//!
//! `keys.json` names the files that count, oldest first. Each is written before
//! it is named, and removed after it is not, so a crash leaves at most a file
//! that nobody uses. A file tells the exact segments that it covers.

use super::run::{self, Covered, Received, Run, Superseded, digest, prefix};
use super::{Stop, in_block, in_blocks};
use crate::blocks::Blocks;
use crate::fs_security::{self, EvidenceAccess};
use crate::writer::DiskBudgetHook;
use crate::{FsError, SegmentMeta, layout};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use vela_compute::Pacer;

pub(super) const DIR: &str = "keys";
const STATE: &str = "keys.json";
const VERSION: u32 = 1;
const SUFFIX: &str = ".run";
/// Segments are read until there are this many keys.
const BATCH: u64 = 1 << 17;
/// A segment with more is left to the queries.
const MAX_BATCH: u64 = 1 << 20;
/// A file with more keys is not merged with others.
const MAX_MERGED: u64 = 1 << 23;
/// How often to look again when the files that `keys.json` names are gone.
const RETRIES: usize = 4;

#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    version: u32,
    /// The number of the next file. None is used twice.
    next: u64,
    files: Vec<String>,
}
impl State {
    fn read(dir: &Path) -> io::Result<Option<Self>> {
        let bytes = match fs_security::read_regular_file_bounded(&dir.join(STATE), 1 << 20) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            bytes => bytes?,
        };
        let state: Option<Self> = serde_json::from_slice(&bytes).ok();
        Ok(state.filter(|state| {
            let known = |name: &String| number(name).is_some_and(|n| n < state.next);
            state.version == VERSION && state.files.iter().all(known)
        }))
    }
}
fn file_name(number: u64) -> String {
    format!("{number:020}{SUFFIX}")
}
fn number(name: &str) -> Option<u64> {
    let number = name.strip_suffix(SUFFIX)?.parse().ok()?;
    (file_name(number) == name).then_some(number)
}

/// The files that count now, as far as they can be read.
pub(super) fn open(stream: &Path) -> Vec<Run> {
    let dir = stream.join(DIR);
    'again: for _ in 0..RETRIES {
        let Ok(Some(state)) = State::read(&dir) else {
            break;
        };
        let mut runs = Vec::new();
        for name in &state.files {
            match fs_security::open_regular_file_read(&dir.join(name)).and_then(Run::open) {
                Ok(run) => runs.push(run),
                // The owner has replaced it.
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue 'again,
                Err(_) => break,
            }
        }
        return runs;
    }
    Vec::new()
}

/// Tells a segment from any other of its generation.
pub(super) fn identity(meta: Option<&SegmentMeta>) -> Option<[u8; 16]> {
    let meta = meta.filter(|meta| meta.blocks.is_some())?;
    Some(digest(meta.footer_sha256.as_ref()?).to_be_bytes())
}

/// What is at a line that [`find`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Expected {
    /// The key.
    Read,
    /// Hardly anything else, but it cannot be read.
    Unread,
}

/// Finds the last record of each of `keys`, whose hashes rise, in `runs`. `hit`
/// gets its place in `keys`, the generation and the line. `segment` gives a
/// generation, or `None` if it does not matter.
pub(super) fn find(
    runs: &[impl std::borrow::Borrow<Run>],
    keys: &[u128],
    pace: &Pacer,
    segment: impl Fn(u64) -> io::Result<Option<SegmentMeta>>,
    mut hit: impl FnMut(usize, u64, u32, Expected),
) -> io::Result<()> {
    let mut left: Vec<usize> = (0..keys.len()).collect();
    for run in runs.iter().rev() {
        if left.is_empty() {
            break;
        }
        let wanted: Vec<u64> = left.iter().map(|&at| prefix(keys[at])).collect();
        let mut found: BTreeMap<u64, Vec<(u32, usize)>> = BTreeMap::new();
        run.borrow().find(&wanted, pace, |at, n, line| {
            found.entry(n).or_default().push((line, left[at]));
        })?;
        let mut done = BTreeSet::new();
        for (n, mut lines) in found {
            let Some(meta) = segment(n)? else {
                continue;
            };
            lines.sort_unstable();
            compare(
                meta.blocks.as_deref(),
                keys,
                &lines,
                pace,
                |line, at, expected| {
                    hit(at, n, line, expected);
                    // Otherwise it can still be in an older file.
                    if expected == Expected::Read {
                        done.insert(at);
                    }
                },
            )?;
        }
        left.retain(|at| !done.contains(at));
    }
    Ok(())
}

/// Compares the keys at some lines, which rise, with those that are expected.
fn compare(
    blocks: Option<&Blocks>,
    keys: &[u128],
    mut lines: &[(u32, usize)],
    pace: &Pacer,
    mut hit: impl FnMut(u32, usize, Expected),
) -> io::Result<()> {
    let unread = |lines: &[(u32, usize)], hit: &mut dyn FnMut(u32, usize, Expected)| {
        for &(line, at) in lines {
            hit(line, at, Expected::Unread);
        }
    };
    let Some(blocks) = blocks else {
        unread(lines, &mut hit);
        return Ok(());
    };
    let mut reader = match blocks.reader() {
        Ok(reader) => reader,
        Err(err) if err.kind() == io::ErrorKind::InvalidData => {
            unread(lines, &mut hit);
            return Ok(());
        }
        Err(err) => return Err(err),
    };
    while let Some(&(first, _)) = lines.first() {
        let next = blocks
            .parts
            .partition_point(|block| block.first_line <= u64::from(first));
        let end = blocks.parts.get(next).map(|block| block.first_line);
        let len = lines.partition_point(|one| end.is_none_or(|end| u64::from(one.0) < end));
        let (here, rest) = lines.split_at(len);
        lines = rest;
        let mut wanted = here.iter().peekable();
        let mut same = Vec::new();
        let read = in_block(
            blocks,
            next.saturating_sub(1),
            &mut reader,
            pace,
            false,
            &mut |line, key, _| {
                while wanted.next_if(|one| u64::from(one.0) < line).is_some() {}
                if wanted.peek().is_some_and(|one| u64::from(one.0) == line) {
                    let hash = digest(key);
                    while let Some(&(line, at)) = wanted.next_if(|one| u64::from(one.0) == line) {
                        if keys[at] == hash {
                            same.push((line, at));
                        }
                    }
                }
                true
            },
        );
        match read {
            Ok(()) => {
                for (line, at) in same {
                    hit(line, at, Expected::Read);
                }
            }
            Err(Stop::Damaged) => unread(here, &mut hit),
            Err(Stop::Failed(err)) => return Err(err),
            Err(_) => return Err(io::Error::other(vela_compute::EXHAUSTED)),
        }
    }
    Ok(())
}

/// A sealed segment, whose blocks are missing if it is damaged. `None` if it was
/// removed. Anything that could be better next time is an error.
fn segment(stream: &Path, n: u64) -> io::Result<Option<SegmentMeta>> {
    if let Some(meta) = Blocks::open(stream, n, None) {
        return Ok(Some(meta));
    }
    let (payload, index) = (layout::payload(stream, n), layout::idx_name(n));
    for path in [payload, stream.join(index)] {
        match fs_security::open_regular_file_read(&path) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            file => file?,
        };
    }
    Ok(Some(SegmentMeta::untrusted(String::new())))
}

/// What the owner of a stream remembers of its segments.
#[derive(Default)]
pub(crate) struct Keeper {
    /// The files, once they were read as a whole.
    runs: Option<Vec<(String, Run)>>,
    next: u64,
    /// Generations without any key.
    without: BTreeSet<u64>,
}

struct Entry {
    hash: u128,
    received: u64,
    /// Its place among the generations.
    at: u32,
    line: u32,
}

/// How a step ends.
enum Step {
    /// There can be more to do.
    More,
    Done,
}

/// What keeping the files up to date needs of its caller.
pub(crate) struct Owner<'a> {
    pub(crate) access: EvidenceAccess,
    pub(crate) budget: Option<&'a dyn DiskBudgetHook>,
    /// Ends the work after a step.
    pub(crate) stop: &'a dyn Fn() -> bool,
}
impl Owner<'_> {
    /// Runs `change`, which adds at most `most` bytes. It returns what it added
    /// and removed. `false` if there is no room.
    fn pay(
        &self,
        most: u64,
        change: impl FnOnce() -> Result<(u64, u64), FsError>,
    ) -> Result<bool, FsError> {
        let guard = match self.budget {
            Some(hook) => {
                let Some(guard) = hook.begin_mutation(most) else {
                    return Ok(false);
                };
                Some(guard)
            }
            None => None,
        };
        let result = change();
        if let Some(guard) = guard {
            match &result {
                Ok((added, removed)) => guard.settle(*added, *removed),
                Err(_) => guard.mark_dirty(),
            }
        }
        result.map(|_| true)
    }
}

/// Room for `keys.json`, which is replaced.
const SMALL: u64 = 64 << 10;

impl Keeper {
    /// Covers the segments that were sealed since, and merges files. Without
    /// room, or after an error, the rest is for the next time.
    pub(crate) fn maintain(&mut self, stream: &Path, owner: &Owner<'_>) -> Result<(), FsError> {
        let dir = stream.join(DIR);
        if !self.is_there(&dir) {
            self.runs = None;
        }
        // What was read before can have been damaged since.
        let mut again = self.runs.is_some();
        loop {
            if self.runs.is_none() {
                self.load(stream, &dir, owner)?;
            }
            match self.step(stream, &dir, owner) {
                Ok(Step::Done) => return Ok(()),
                Ok(Step::More) => {}
                Err(err) => {
                    self.runs = None;
                    if !std::mem::take(&mut again) {
                        return Err(err);
                    }
                }
            }
            if (owner.stop)() {
                return Ok(());
            }
        }
    }

    /// Whether the files that count are still those that were read.
    fn is_there(&self, dir: &Path) -> bool {
        let runs = self.runs.as_deref().unwrap_or_default();
        let named = match State::read(dir) {
            Ok(state) => state.unwrap_or_default().files,
            Err(_) => return false,
        };
        let len = |name: &String| dir.join(name).symlink_metadata().map(|file| file.len());
        named.len() == runs.len()
            && (named.iter().zip(runs)).all(|(named, (name, run))| {
                named == name && len(name).is_ok_and(|len| len == run.len)
            })
    }

    fn load(&mut self, stream: &Path, dir: &Path, owner: &Owner<'_>) -> Result<(), FsError> {
        let state = State::read(dir)?.unwrap_or_default();
        self.next = state.next;
        let pace = super::unlimited();
        let mut runs: Vec<(String, Run)> = Vec::new();
        for name in &state.files {
            let run = fs_security::open_regular_file_read(&dir.join(name)).and_then(Run::open);
            let Ok(run) = run else { break };
            let mut covered = run.covered.iter().filter(|one| !one.damaged);
            let fits = runs
                .last()
                .is_none_or(|(_, last)| last.last() < run.first())
                && run.verify(&pace).is_ok()
                && covered.all(|one| match segment(stream, one.n) {
                    Ok(Some(meta)) => identity(Some(&meta)) == Some(one.id),
                    removed => removed.is_ok(),
                });
            if !fits {
                break;
            }
            runs.push((name.clone(), run));
        }
        let kept = runs.len();
        self.runs = Some(runs);
        let Ok(entries) = dir.read_dir() else {
            return Ok(());
        };
        // A file that is there although it was not named can have any number.
        let mut others = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let used = number(name);
            self.next = self.next.max(used.map_or(0, |n| n.saturating_add(1)));
            let is_old = used.is_some() || name.strip_suffix(".tmp").is_some();
            if is_old && !state.files[..kept].iter().any(|kept| kept == name) {
                others.push(entry.path());
            }
        }
        if kept < state.files.len() {
            owner.pay(SMALL, || self.publish(stream, dir, owner))?;
        }
        if !others.is_empty() {
            owner.pay(0, || Ok((0, others.iter().map(|path| remove(path)).sum())))?;
        }
        Ok(())
    }

    /// Names the files that count.
    fn publish(
        &mut self,
        stream: &Path,
        dir: &Path,
        owner: &Owner<'_>,
    ) -> Result<(u64, u64), FsError> {
        let runs = self.runs.as_deref().unwrap_or_default();
        let state = State {
            version: VERSION,
            next: self.next,
            files: runs.iter().map(|(name, _)| name.clone()).collect(),
        };
        if !dir.exists() {
            fs_security::ensure_dir_with_access(dir, owner.access)?;
            fs_security::sync_dir(stream)?;
        }
        let path = dir.join(STATE);
        let old = path.symlink_metadata().map_or(0, |file| file.len());
        let bytes = serde_json::to_vec(&state).map_err(io::Error::other)?;
        fs_security::atomic_write_evidence(&path, &bytes, owner.access)?;
        Ok((bytes.len() as u64, old))
    }

    /// Writes a file and puts it in the place of the last `replaced` ones.
    /// Leaves everything as it was if there is no room.
    fn replace(
        &mut self,
        stream: &Path,
        dir: &Path,
        owner: &Owner<'_>,
        range: std::ops::Range<usize>,
        most: u64,
        write: impl FnOnce(&mut BufWriter<&mut std::fs::File>, &[(String, Run)]) -> io::Result<()>,
    ) -> Result<bool, FsError> {
        owner.pay(most + SMALL, || {
            if !dir.exists() {
                fs_security::ensure_dir_with_access(dir, owner.access)?;
                fs_security::sync_dir(stream)?;
            }
            let name = file_name(self.next);
            self.next += 1;
            let path = dir.join(&name);
            let runs = self.runs.as_mut().expect("it was loaded");
            let mut temp = fs_security::create_pinned_evidence_temp_file(&path, owner.access)?;
            let mut out = BufWriter::with_capacity(1 << 16, temp.file_mut()?);
            write(&mut out, &runs[range.clone()])?;
            out.flush()?;
            drop(out);
            match temp.sync_and_publish(&path)? {
                fs_security::AtomicWriteOutcome::Synced => {}
                fs_security::AtomicWriteOutcome::PublishedUnsynced(err) => return Err(err.into()),
            }
            let run = Run::open(fs_security::open_regular_file_read(&path)?)?;
            let len = run.len;
            let old: Vec<_> = runs.splice(range, [(name, run)]).collect();
            let (added, mut removed) = self.publish(stream, dir, owner)?;
            for (name, _) in old {
                removed += remove(&dir.join(name));
            }
            Ok((added + len, removed))
        })
    }

    /// Leaves out the files that `keep` refuses.
    fn retain(
        &mut self,
        stream: &Path,
        dir: &Path,
        owner: &Owner<'_>,
        keep: impl Fn(usize, &Run) -> bool,
    ) -> Result<Step, FsError> {
        let all = self.runs.take().unwrap_or_default();
        let (mut runs, mut old) = (Vec::new(), Vec::new());
        for (at, (name, run)) in all.into_iter().enumerate() {
            if keep(at, &run) {
                runs.push((name, run));
            } else {
                old.push(dir.join(name));
            }
        }
        self.runs = Some(runs);
        let paid = owner.pay(SMALL, || {
            let (added, removed) = self.publish(stream, dir, owner)?;
            Ok((
                added,
                removed + old.iter().map(|path| remove(path)).sum::<u64>(),
            ))
        })?;
        if paid {
            return Ok(Step::More);
        }
        self.runs = None;
        Ok(Step::Done)
    }

    fn step(&mut self, stream: &Path, dir: &Path, owner: &Owner<'_>) -> Result<Step, FsError> {
        let mut forms: BTreeMap<u64, u8> = BTreeMap::new();
        for (n, form) in layout::store_names(stream)? {
            *forms.entry(n).or_default() |= 1 << form;
        }
        self.without.retain(|n| forms.contains_key(n));
        let runs = self.runs.as_deref().unwrap_or_default();
        // Generations with keys that no file covers, oldest first.
        let mut wanted = Vec::new();
        let mut keys = 0;
        for (&n, &form) in &forms {
            // It is not sealed, or its raw copy still counts.
            if form != 0b110 {
                break;
            }
            if self.without.contains(&n) {
                continue;
            }
            let at = runs.partition_point(|(_, run)| run.last() < n);
            let covered = runs.get(at).and_then(|(_, run)| run.covered(n));
            if covered.is_some_and(|covered| !covered.damaged) {
                continue;
            }
            let Some(meta) = segment(stream, n)? else {
                continue;
            };
            if covered.is_some() && !readable(&meta)? {
                continue;
            }
            if covered.is_none() && !super::segment_may_have_key(&meta) {
                self.without.insert(n);
                continue;
            }
            if at < runs.len() {
                // What comes after it was made without it.
                return self.retain(stream, dir, owner, |file, _| file < at);
            }
            let more = meta.record_count;
            if more > MAX_BATCH || !wanted.is_empty() && keys + more > BATCH {
                break;
            }
            keys += more;
            wanted.push((n, meta));
        }
        let tidied = self.tidy(stream, dir, owner, &|n| forms.contains_key(&n))?;
        if matches!(tidied, Step::More) || wanted.is_empty() {
            return Ok(tidied);
        }
        self.cover(stream, dir, owner, wanted)
    }

    /// Makes a file for these generations.
    fn cover(
        &mut self,
        stream: &Path,
        dir: &Path,
        owner: &Owner<'_>,
        wanted: Vec<(u64, SegmentMeta)>,
    ) -> Result<Step, FsError> {
        let pace = super::unlimited();
        let mut covered: Vec<Covered> = Vec::new();
        let mut entries: Vec<Entry> = Vec::new();
        let mut received: Option<Received> = None;
        for (n, meta) in wanted {
            let before = (entries.len(), received);
            let at = covered.len() as u32;
            let read = match &meta.blocks {
                None => Err(Stop::Damaged),
                Some(blocks) => in_blocks(blocks, &pace, &mut |line, key, time| {
                    entries.push(Entry {
                        hash: digest(key),
                        received: time,
                        at,
                        line: line as u32,
                    });
                    let one = Received::at(time);
                    received = Some(received.map_or(one, |all| all.then(one)));
                    true
                }),
            };
            let damaged = match read {
                Ok(()) => false,
                Err(Stop::Damaged) => true,
                Err(Stop::Failed(err)) => return Err(err.into()),
                Err(_) => return Err(io::Error::other(vela_compute::EXHAUSTED).into()),
            };
            if damaged {
                entries.truncate(before.0);
                received = before.1;
            }
            let blocks = meta.blocks.iter().flat_map(|blocks| &blocks.columns.blocks);
            let lines: usize = blocks.map(|(_, parts)| parts.lines).sum();
            let id = if damaged { None } else { identity(Some(&meta)) };
            covered.push(Covered {
                n,
                id: id.unwrap_or_default(),
                lines: u32::try_from(lines).map_err(|_| crate::col::damaged())?,
                damaged,
            });
        }
        // Equal keys stay in the order of their records.
        entries.sort_unstable_by_key(|one| (one.hash, one.at, one.line));
        let mut superseded = Vec::new();
        let mut hashes = Vec::new();
        let mut firsts = Vec::new();
        for (at, one) in entries.iter().enumerate() {
            if at > 0 && entries[at - 1].hash == one.hash {
                let old = &entries[at - 1];
                superseded.push(Superseded {
                    n: covered[old.at as usize].n,
                    line: old.line,
                    by: covered[one.at as usize].n,
                    received: one.received,
                });
            } else {
                hashes.push(one.hash);
                firsts.push(at);
            }
        }
        let runs: Vec<&Run> = self.runs.iter().flatten().map(|(_, run)| run).collect();
        find(
            &runs,
            &hashes,
            &pace,
            |n| segment(stream, n),
            |key, n, line, _| {
                let one = &entries[firsts[key]];
                superseded.push(Superseded {
                    n,
                    line,
                    by: covered[one.at as usize].n,
                    received: one.received,
                });
            },
        )?;
        superseded.sort_unstable();
        superseded.dedup_by_key(|one| (one.n, one.line));
        let mut before = Vec::new();
        let mut lines = 0;
        for one in &covered {
            before.push(lines);
            lines += u64::from(one.lines);
        }
        let most = (entries.len() * 16 + superseded.len() * 40 + covered.len() * 40) as u64;
        let end = self.runs.as_ref().map_or(0, Vec::len);
        let written = self.replace(stream, dir, owner, end..end, most, |out, _| {
            let keys = |take: &mut run::Take<'_>| {
                for (at, one) in entries.iter().enumerate() {
                    if entries.get(at + 1).is_none_or(|next| next.hash != one.hash) {
                        take(
                            prefix(one.hash),
                            before[one.at as usize] + u64::from(one.line),
                        )?;
                    }
                }
                Ok(())
            };
            let mut all = superseded.iter();
            let superseded = || Ok(all.next().copied());
            run::write(
                out,
                &covered,
                received.unwrap_or_default(),
                keys,
                superseded,
            )
        })?;
        Ok(if written { Step::More } else { Step::Done })
    }

    /// Merges the last files once they are as large as the one before them, so
    /// that there are few and each key is written a few times. Drops what
    /// belongs to removed segments.
    fn tidy(
        &mut self,
        stream: &Path,
        dir: &Path,
        owner: &Owner<'_>,
        there: &dyn Fn(u64) -> bool,
    ) -> Result<Step, FsError> {
        let runs = self.runs.as_deref().unwrap_or_default();
        let gone = |run: &Run| run.covered.iter().all(|one| !there(one.n));
        if runs.iter().any(|(_, run)| gone(run)) {
            return self.retain(stream, dir, owner, |_, run| !gone(run));
        }
        // A file without keys counts, as it is opened too.
        let weight = |run: &Run| run.keys + run.superseded + 1024;
        let mut from = runs.len();
        let mut newer = 0;
        for (at, (_, run)) in runs.iter().enumerate().rev() {
            let own = weight(run);
            if at + 1 < runs.len() && own <= newer && own + newer <= MAX_MERGED {
                from = at;
            }
            newer += own;
        }
        let mut range = from..runs.len();
        if range.is_empty() {
            let lines = |run: &Run, all: bool| -> u64 {
                let covered = run.covered.iter().filter(|one| all || there(one.n));
                covered.map(|one| u64::from(one.lines)).sum()
            };
            let old = |run: &Run| lines(run, false) * 2 < lines(run, true);
            let Some(at) = runs.iter().position(|(_, run)| old(run)) else {
                return Ok(Step::Done);
            };
            range = at..at + 1;
        }
        let bytes: u64 = runs[range.clone()].iter().map(|(_, run)| run.len).sum();
        let pace = super::unlimited();
        // Places can need one more byte each.
        let keys: u64 = runs[range.clone()].iter().map(|(_, run)| run.keys).sum();
        let written = self.replace(stream, dir, owner, range, bytes + 3 * keys, |out, runs| {
            let runs: Vec<&Run> = runs.iter().map(|(_, run)| run).collect();
            run::merge(out, &runs, there, &pace)
        })?;
        Ok(if written { Step::More } else { Step::Done })
    }
}

/// Whether all keys of a segment can be read.
fn readable(meta: &SegmentMeta) -> io::Result<bool> {
    let Some(blocks) = &meta.blocks else {
        return Ok(false);
    };
    match in_blocks(blocks, &super::unlimited(), &mut |_, _, _| true) {
        Ok(()) => Ok(true),
        Err(Stop::Failed(err)) => Err(err),
        Err(_) => Ok(false),
    }
}

/// Removes a file that no longer counts, and returns its size. What stays is
/// removed when the files are loaded.
fn remove(path: &Path) -> u64 {
    let len = path.symlink_metadata().map_or(0, |file| file.len());
    #[cfg(test)]
    if crate::raw::boundary("keys_remove").is_err() {
        return 0;
    }
    std::fs::remove_file(path).map_or(0, |()| len)
}
