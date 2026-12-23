//! Which records of a stream are current: of those with the same `vela.key`,
//! only the last one in the order of files and lines, whatever their times say.
//!
//! The owner of a stream keeps, for its sealed segments, which records a later
//! one replaces and where the last one of each key is (`keys/`). So a query
//! decodes only the keys of the files that these do not cover yet, looks them
//! up there, and learns which lines to leave out. What is missing or does not
//! fit is found by reading all keys instead.
//!
//! A stream without any key costs no more than a look at the footers and a
//! search of the active file.

pub(crate) mod build;
mod run;
#[cfg(test)]
mod tests;

use crate::blocks::{BlockReader, Blocks};
use crate::compute::columns;
use crate::raw::fold::Map;
use crate::scan::{self, MAX_OFFLINE_LINE_BYTES, StoreFile, read_bounded_line};
use crate::{FsError, SegmentMeta, compute, layout};
use build::{Expected, find, identity};
use memchr::memmem;
use run::{Received, Run, digest};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read};
use std::path::Path;
use std::sync::Arc;
use vela_compute::Pacer;
use vela_core::{Line, VELA_KEY_ATTR, classify, extract_vela_key_map};

/// The order of a file, and the line there.
type Order = (u8, u64);

/// What is known of the keys of a stream.
#[derive(Debug, Default)]
pub struct KeyResolution {
    pub(crate) keyed: bool,
    unreadable: usize,
    out_of_time: bool,
    budget_exceeded: bool,
}

impl KeyResolution {
    /// Whether no record can have a key.
    #[must_use]
    pub fn is_unkeyed(&self) -> bool {
        !self.keyed
    }
    /// Whether current records may be left out.
    #[must_use]
    pub fn incomplete(&self) -> bool {
        self.unreadable > 0 || self.out_of_time || self.budget_exceeded
    }
    /// Files whose keys could not be read.
    #[must_use]
    pub fn unreadable(&self) -> usize {
        self.unreadable
    }
    #[must_use]
    pub fn out_of_time(&self) -> bool {
        self.out_of_time
    }
    /// Why coverage is partial.
    #[must_use]
    pub fn reasons(&self) -> Vec<String> {
        let mut out = Vec::new();
        if self.budget_exceeded {
            out.push("vela.key index exceeded memory limit".into());
        }
        if self.out_of_time {
            out.push(vela_compute::EXHAUSTED.into());
        }
        if self.unreadable > 0 {
            out.push(format!(
                "vela.key resolution skipped {} unreadable files",
                self.unreadable
            ));
        }
        out
    }
}

/// Which records of a file are current. By default all are.
#[derive(Debug, Clone, Default)]
pub(crate) struct Current {
    /// Lines that a later record replaces, which rise.
    hidden: Arc<[u32]>,
    /// From this line on, whether a record with a key is current is not known.
    until: Option<u64>,
    /// Not even which records have a key is known.
    none: bool,
}

impl Current {
    /// Stands for the set of records of the file that later ones replace: `0` for
    /// none. `None` if they are not known.
    pub(crate) fn replaced(&self) -> Option<u64> {
        if self.none || self.until.is_some() {
            return None;
        }
        if self.hidden.is_empty() {
            return Some(0);
        }
        let mut hash = Sha256::new();
        for line in self.hidden.iter() {
            hash.update(line.to_le_bytes());
        }
        let start = hash.finalize()[..8].try_into().unwrap_or_default();
        Some(u64::from_le_bytes(start).max(1))
    }
    /// Only records without a key.
    pub(crate) fn unknown() -> Self {
        Self {
            until: Some(0),
            ..Self::default()
        }
    }
    /// Whether it takes more than the number of a line to tell.
    pub(crate) fn needs_keys(&self) -> bool {
        self.until.is_some()
    }
    /// Whether a line is current, and `keyed` tells whether it has a key.
    pub(crate) fn has(&self, line: u64, keyed: impl FnOnce() -> bool) -> bool {
        let hidden = || u32::try_from(line).is_ok_and(|at| self.hidden.binary_search(&at).is_ok());
        let unknown = || self.until.is_some_and(|until| line >= until) && keyed();
        if self.none || unknown() {
            return false;
        }
        self.hidden.is_empty() || !hidden()
    }
    pub(crate) fn has_line(&self, line: u64, text: &str) -> bool {
        self.has(line, || has_key(text))
    }
    fn hidden_in(&self, blocks: &Blocks, number: usize) -> &[u32] {
        let first = blocks.parts[number].first_line;
        let end = first + blocks.columns.blocks[number].1.lines as u64;
        let at = |line| self.hidden.partition_point(|&at| u64::from(at) < line);
        &self.hidden[at(first)..at(end)]
    }
    /// Whether all records of a block are current.
    pub(crate) fn has_all(&self, blocks: &Blocks, number: usize) -> bool {
        if self.needs_keys() && blocks.columns.block_may_contain_path(number, VELA_KEY_ATTR) {
            return false;
        }
        self.hidden.is_empty() || self.hidden_in(blocks, number).is_empty()
    }
    /// The rows of a block that are not current, unless it
    /// [needs keys](Self::needs_keys).
    pub(crate) fn hidden_rows(
        &self,
        blocks: &Blocks,
        number: usize,
        reader: &mut crate::col::file::Reader,
    ) -> io::Result<Vec<u32>> {
        if self.hidden.is_empty() {
            return Ok(Vec::new());
        }
        let first = blocks.parts[number].first_line;
        let lines = self.hidden_in(blocks, number).iter();
        let lines: Vec<u32> = lines.map(|&at| (u64::from(at) - first) as u32).collect();
        columns::keys::rows_of(blocks, number, reader, &lines)
    }
}

/// Whether the text of a line is a record with a key.
pub(crate) fn has_key(line: &str) -> bool {
    line.contains("\"vela.key\"") && matches!(key_of(line), Ok(Some(_)))
}

/// Fast negative check for a sealed segment (`VLC1` footer paths).
/// Returns `true` if any block may contain `vela.key` (including when footer/paths are incomplete).
#[must_use]
pub(crate) fn segment_may_have_key(meta: &SegmentMeta) -> bool {
    meta.blocks
        .as_ref()
        .is_none_or(|blocks| blocks.columns.may_contain_path(VELA_KEY_ATTR))
}

/// Fast SIMD substring check on an active file's committed prefix (`reader_group` safe).
/// Returns `Ok(true)` if `"vela.key"` appears in the committed prefix, `Ok(false)` if proven absent,
/// or `Err` if the file could not be read.
fn active_may_have_key(path: &Path, pace: &Pacer) -> Result<bool, std::io::Error> {
    let (reader, _expected) = match layout::open_active_bounded(path) {
        Ok(opened) => opened,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if let Some((_, meta)) = layout::sealed_since(path, Some(pace)) {
                return Ok(segment_may_have_key(&meta));
            }
            return Err(err);
        }
        Err(err) => return Err(err),
    };
    names_key(reader, pace)
}

/// Whether `"vela.key"` appears in a text, or could.
fn names_key(mut reader: impl Read, pace: &Pacer) -> io::Result<bool> {
    let finder = memmem::Finder::new(b"\"vela.key\"");
    let mut buf = vec![0_u8; 64 * 1024];
    let mut overlap = [0_u8; 16];
    let mut overlap_len = 0_usize;
    let needle_len = b"\"vela.key\"".len();
    loop {
        if pace.expired() {
            return Ok(true);
        }
        let n = reader.read(&mut buf)?;
        if n == 0 {
            return Ok(false);
        }
        if !pace.batch(n) {
            return Ok(true);
        }
        if overlap_len > 0 {
            let mut bridge = [0_u8; 32];
            bridge[..overlap_len].copy_from_slice(&overlap[..overlap_len]);
            let take = (needle_len - 1).min(n);
            bridge[overlap_len..overlap_len + take].copy_from_slice(&buf[..take]);
            if finder.find(&bridge[..overlap_len + take]).is_some() {
                return Ok(true);
            }
        }
        if finder.find(&buf[..n]).is_some() {
            return Ok(true);
        }
        let keep = (needle_len - 1).min(n);
        overlap[..keep].copy_from_slice(&buf[n - keep..n]);
        overlap_len = keep;
    }
}

/// Conservative check whether any deletable file in `dir` may contain `vela.key` records.
/// Used by retention on non-kept streams to preserve generation-order eviction.
/// Unreadable segments are never deleted by retention, so only readable segments and
/// active files can hold a newer key update whose eviction would resurrect an older copy.
#[must_use]
pub(crate) fn dir_may_have_keys(dir: &Path) -> bool {
    let pace = crate::interactive();
    let Ok(listing) = layout::list_for_query(dir, Some(&pace)) else {
        return true;
    };
    if listing.segments.iter().any(|(_, meta)| {
        meta.blocks
            .as_ref()
            .is_some_and(|blocks| blocks.columns.may_contain_path(VELA_KEY_ATTR))
    }) {
        return true;
    }
    for path in &listing.actives {
        match active_may_have_key(path, &pace) {
            Ok(true) | Err(_) => return true,
            Ok(false) => {}
        }
    }
    false
}

/// The key of a line and when it was received.
fn key_of(line: &str) -> Result<Option<(String, u64)>, Stop> {
    Ok(match classify(line).ok_or(Stop::Damaged)? {
        Line::Record(record) => extract_vela_key_map(&record.attributes)
            .map(|key| (key.to_owned(), record.received_unix_nano)),
        Line::Legacy(row) => {
            vela_core::extract_vela_key(&row.fields).map(|key| (key.to_owned(), 0))
        }
        Line::Definition(..) | Line::Epoch(..) | Line::UnknownKind => None,
    })
}

/// For the owner of a stream.
fn unlimited() -> Pacer {
    compute::fast()
}

/// Why reading keys ended early.
#[derive(Debug)]
enum Stop {
    /// Not all of the file can be read.
    Damaged,
    OutOfTime,
    /// Whoever got them wants no more.
    Full,
    Failed(io::Error),
}
impl Stop {
    fn of(err: io::Error, pace: &Pacer) -> Self {
        match err.kind() {
            _ if pace.expired() => Self::OutOfTime,
            io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => Self::Damaged,
            _ => Self::Failed(err),
        }
    }
}

/// Takes the line of a record in its file, its key, and when it was received.
/// `false` ends it.
type Take<'t> = dyn FnMut(u64, &str, u64) -> bool + 't;

/// Reads the keys of one block. Without `received`, the times are not right.
fn in_block(
    blocks: &Blocks,
    number: usize,
    reader: &mut BlockReader<'_>,
    pace: &Pacer,
    received: bool,
    take: &mut Take<'_>,
) -> Result<(), Stop> {
    let block = &blocks.parts[number];
    let failed = |err| Stop::of(err, pace);
    let mut go_on = true;
    let from_columns = &mut |line: u32, key: &str, time| {
        go_on = go_on && take(block.first_line + u64::from(line), key, time);
    };
    let columns = &mut reader.columns;
    let known = columns::keys::visit(blocks, number, columns, pace, received, from_columns);
    if known.map_err(failed)?.is_none() {
        if !pace.batch(block.stored_bytes()) {
            return Err(Stop::OutOfTime);
        }
        let text = reader.read(number).map_err(failed)?;
        for (at, line) in (block.first_line..).zip(text.lines.lines()) {
            if at % 256 == 255 && !pace.batch(0) {
                return Err(Stop::OutOfTime);
            }
            if line.contains("\"vela.key\"")
                && let Some((key, time)) = key_of(line)?
            {
                go_on = go_on && take(at, &key, time);
            }
        }
    }
    if go_on { Ok(()) } else { Err(Stop::Full) }
}

/// Reads all keys of a segment.
fn in_blocks(blocks: &Blocks, pace: &Pacer, take: &mut Take<'_>) -> Result<(), Stop> {
    let mut reader = blocks.reader().map_err(|err| Stop::of(err, pace))?;
    for number in 0..blocks.parts.len() {
        if !blocks.columns.block_may_contain_path(number, VELA_KEY_ATTR) {
            continue;
        }
        if pace.expired() {
            return Err(Stop::OutOfTime);
        }
        in_block(blocks, number, &mut reader, pace, true, take)?;
    }
    Ok(())
}

/// Reads all keys of a file without blocks, and returns the number of its lines.
/// The last line of an active file can still be incomplete.
fn in_lines(
    text: impl Read,
    active: bool,
    expected: Option<u64>,
    pace: &Pacer,
    take: &mut Take<'_>,
) -> Result<u64, Stop> {
    let mut reader = BufReader::with_capacity(64 * 1024, text);
    let mut buf = Vec::with_capacity(4096);
    let (mut lines, mut read) = (0_u64, 0_u64);
    loop {
        if lines.is_multiple_of(256) && !pace.batch(0) {
            return Err(Stop::OutOfTime);
        }
        let next = next_line(&mut reader, &mut buf).map_err(|err| Stop::of(err, pace))?;
        let Some((len, line)) = next else { break };
        read += len as u64;
        if active && !line.ends_with('\n') {
            if expected.is_some() {
                return Err(Stop::Damaged);
            }
            break;
        }
        let line = line.trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            continue;
        }
        if line.contains("\"vela.key\"")
            && let Some((key, time)) = key_of(line)?
            && !take(lines, &key, time)
        {
            return Err(Stop::Full);
        }
        lines += 1;
    }
    if expected.is_some_and(|expected| expected != read) {
        return Err(Stop::Damaged);
    }
    Ok(lines)
}

fn next_line<'b>(
    reader: &mut impl BufRead,
    buf: &'b mut Vec<u8>,
) -> io::Result<Option<(usize, &'b str)>> {
    let Some((len, long)) = read_bounded_line(reader, buf, MAX_OFFLINE_LINE_BYTES)? else {
        return Ok(None);
    };
    match std::str::from_utf8(buf) {
        Ok(line) if !long => Ok(Some((len, line))),
        _ => Err(io::ErrorKind::InvalidData.into()),
    }
}

/// Reads all keys of a file. Returns the number of its lines if it can grow.
fn in_file(file: &StoreFile, pace: &Pacer, take: &mut Take<'_>) -> Result<Option<u64>, Stop> {
    let failed = |err| Stop::of(err, pace);
    let sealed;
    let (path, meta) = if let Some(meta) = &file.meta {
        (&file.path, meta)
    } else {
        match layout::open_active_bounded(&file.path) {
            Ok((text, expected)) => {
                let text = compute::metered(text, pace, true);
                return in_lines(text, true, expected, pace, take).map(Some);
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                sealed = layout::sealed_since(&file.path, Some(pace)).ok_or(Stop::Damaged)?;
                (&sealed.0, &sealed.1)
            }
            Err(err) => return Err(failed(err)),
        }
    };
    if let Some(blocks) = &meta.blocks {
        return in_blocks(blocks, pace, take).map(|()| None);
    }
    if !meta.is_trusted_for(path) {
        return Err(Stop::Damaged);
    }
    let text = meta.sealed_text(path).map_err(failed)?;
    in_lines(compute::metered(text, pace, false), false, None, pace, take).map(|_| None)
}

/// Whether readers can meet keys in a file that can have some, but cannot be
/// read as a whole.
fn shows_keys(file: &StoreFile, pace: &Pacer) -> bool {
    let has_blocks = |meta: &SegmentMeta| meta.blocks.is_some();
    file.meta.as_ref().is_none_or(has_blocks)
        || crate::col::file::unverified_text(&file.path)
            .is_ok_and(|text| names_key(text, pace).unwrap_or(false))
}

/// The files in `keys/` that fit the files of a query.
#[derive(Default)]
struct Covering {
    runs: Vec<Run>,
    /// The generations of the query that they cover. An active file has been
    /// sealed since.
    files: BTreeMap<u64, Option<SegmentMeta>>,
    /// Those of them that cannot be read.
    damaged: Vec<Order>,
}

impl Covering {
    /// `keyed` are the files that can have keys.
    fn of(dir: &Path, files: &[StoreFile], keyed: &[usize], pace: &Pacer) -> Self {
        let mut all = Self::default();
        let mut listed = BTreeMap::new();
        for (at, file) in files.iter().enumerate() {
            if file.order.0 == 2 {
                listed.insert(file.order.1, (at, false));
            }
        }
        for &at in keyed {
            if let Some(file) = listed.get_mut(&files[at].order.1) {
                file.1 = true;
            }
        }
        let mut from = 0;
        // What comes after a file that does not fit was made with it.
        for run in build::open(dir) {
            if run.covered.is_empty() || run.first() < from {
                break;
            }
            let mut fits = BTreeMap::new();
            let mut damaged = Vec::new();
            for (&n, &(at, keyed)) in listed.range(from..=run.last()) {
                let file = &files[at];
                let Some(covered) = run.covered(n) else {
                    if keyed {
                        return all;
                    }
                    continue;
                };
                if covered.damaged {
                    // It could have been repaired.
                    match in_file(file, pace, &mut |_, _, _| true) {
                        Err(Stop::Damaged) => damaged.push(file.order),
                        _ => return all,
                    }
                    fits.insert(n, None);
                    continue;
                }
                let sealed = match &file.meta {
                    Some(_) => None,
                    None if file.path.symlink_metadata().is_ok() => return all,
                    None => layout::sealed_since(&file.path, Some(pace)).map(|(_, meta)| meta),
                };
                if identity(sealed.as_ref().or(file.meta.as_ref())) != Some(covered.id) {
                    return all;
                }
                fits.insert(n, sealed);
            }
            from = run.last() + 1;
            all.runs.push(run);
            all.files.append(&mut fits);
            all.damaged.append(&mut damaged);
        }
        all
    }
}

/// What a query knows of the keys of its files.
#[derive(Default)]
struct Found {
    /// By the order of their files.
    hidden: BTreeMap<Order, Vec<u32>>,
    /// The number of lines of files that can grow.
    ends: BTreeMap<Order, u64>,
    /// Older records can have a later one there.
    damaged: Option<Order>,
    keys: KeyResolution,
    /// Whether there is any key at all.
    any: bool,
}

/// What an entry of a map of hashes takes.
const ENTRY: usize = 64;

impl Found {
    fn damaged(&mut self, order: Order) {
        self.keys.unreadable += 1;
        self.damaged = self.damaged.max(Some(order));
    }

    /// Reads the keys of the files that `covering` does not have, and looks
    /// them up there. An error is one of what it has.
    fn read(
        files: &[StoreFile],
        keyed: &[usize],
        covering: &Covering,
        as_of: Option<u64>,
        pace: &Pacer,
    ) -> io::Result<Self> {
        let mut found = Self {
            keys: KeyResolution {
                keyed: true,
                ..KeyResolution::default()
            },
            any: !covering.runs.is_empty(),
            ..Self::default()
        };
        for &order in &covering.damaged {
            found.damaged(order);
        }
        let limit = (pace.limits.max_memory_bytes / 4).max(1024 * 1024);
        let mut newest: Map<u128, (Order, u32)> = Map::default();
        let mut held = 0;
        let mut received: Option<Received> = None;
        for &at in keyed {
            let file = &files[at];
            let order = file.order;
            if order.0 == 2 && covering.files.contains_key(&order.1) {
                continue;
            }
            let hidden = &mut found.hidden;
            let read = in_file(file, pace, &mut |line, key, time| {
                let one = Received::at(time);
                received = Some(received.map_or(one, |all| all.then(one)));
                if as_of.is_some_and(|as_of| time > as_of) {
                    return true;
                }
                let Ok(line) = u32::try_from(line) else {
                    return false;
                };
                if let Some((order, line)) = newest.insert(digest(key), (order, line)) {
                    hidden.entry(order).or_default().push(line);
                    held += size_of::<u32>();
                } else {
                    held += ENTRY;
                }
                held <= limit
            });
            match read {
                Ok(Some(lines)) => {
                    found.ends.insert(order, lines);
                }
                Ok(None) => {}
                Err(Stop::Full) => {
                    found.any = true;
                    found.keys.budget_exceeded = true;
                    return Ok(found);
                }
                Err(Stop::OutOfTime) => {
                    found.keys.out_of_time = true;
                    return Ok(found);
                }
                Err(Stop::Damaged | Stop::Failed(_)) => {
                    found.any |= shows_keys(file, pace);
                    found.damaged(order);
                }
            }
        }
        found.any |= received.is_some();
        if covering.runs.is_empty() {
            return Ok(found);
        }

        // Where the clock went back, the record that replaces another can be
        // later than a time that the one after it is not later than.
        let times = covering.runs.iter().filter(|run| run.keys > 0);
        let times = times.map(|run| run.received).chain(received);
        let back = times.reduce(Received::then).map_or(0, |all| all.back);
        if as_of.is_some_and(|as_of| as_of < back) {
            return Err(io::Error::other("the records are not in the order of time"));
        }
        let last = files.iter().map(|file| file.order.1).max().unwrap_or(0);
        for run in &covering.runs {
            let mut superseded = run.superseded(pace);
            let mut lines: (u64, Option<&mut Vec<u32>>) = (0, None);
            while let Some(one) = superseded.next()? {
                if one.by > last || as_of.is_some_and(|as_of| one.received > as_of) {
                    continue;
                }
                if lines.0 != one.n {
                    let known = covering.files.contains_key(&one.n);
                    let of_file = known.then(|| found.hidden.entry((2, one.n)).or_default());
                    lines = (one.n, of_file);
                }
                if let Some(lines) = &mut lines.1 {
                    lines.push(one.line);
                    held += size_of::<u32>();
                }
            }
            if held > limit {
                found.keys.budget_exceeded = true;
                return Ok(found);
            }
        }
        let mut hashes: Vec<u128> = newest.into_keys().collect();
        hashes.sort_unstable();
        let segment = |n: u64| {
            let Some(sealed) = covering.files.get(&n) else {
                return Ok(None);
            };
            let listed = || files.iter().find(|file| file.order == (2, n))?.meta.clone();
            Ok(sealed.clone().or_else(listed))
        };
        let mut unread = std::collections::BTreeSet::new();
        find(
            &covering.runs,
            &hashes,
            pace,
            segment,
            |_, n, line, expected| {
                found.hidden.entry((2, n)).or_default().push(line);
                if expected == Expected::Unread {
                    unread.insert(n);
                }
            },
        )?;
        found.keys.unreadable += unread.len();
        Ok(found)
    }

    /// Tells each file which of its records are current.
    fn tell(mut self, files: &mut [StoreFile]) -> KeyResolution {
        let none = self.keys.out_of_time || self.keys.budget_exceeded;
        for file in files {
            let order = file.order;
            // Damage can have changed the names of fields.
            let is_salvaged = (file.meta.as_ref())
                .is_some_and(|meta| meta.blocks.is_none() && !meta.is_trusted_for(&file.path));
            file.current = if is_salvaged {
                Current {
                    none: true,
                    ..Current::unknown()
                }
            } else if none || self.damaged.is_some_and(|damaged| order <= damaged) {
                Current::unknown()
            } else {
                let mut hidden = self.hidden.remove(&order).unwrap_or_default();
                hidden.sort_unstable();
                hidden.dedup();
                Current {
                    hidden: hidden.into(),
                    until: self.ends.get(&order).copied(),
                    none: false,
                }
            };
        }
        self.keys
    }
}

/// Finds which records of `files` are current, and tells each file. These must
/// be the files that are read then.
pub(crate) fn resolve_for_files(
    dir: &Path,
    files: &mut [StoreFile],
    listing_unreadable: usize,
    as_of_received_ns: Option<u64>,
    pace: &Pacer,
) -> KeyResolution {
    let mut keyed = Vec::new();
    let mut found = Found::default();
    for (at, file) in files.iter().enumerate() {
        match &file.meta {
            Some(meta) if !segment_may_have_key(meta) => {}
            Some(_) => keyed.push(at),
            None => match active_may_have_key(&file.path, pace) {
                Ok(true) => keyed.push(at),
                // It can get some before it is read.
                Ok(false) => {
                    found.ends.insert(file.order, 0);
                }
                Err(_) => found.damaged(file.order),
            },
        }
    }
    if keyed.is_empty() && found.damaged.is_none() {
        return KeyResolution::default();
    }
    if listing_unreadable > 0 {
        // A file that is not listed could have a later record of any key.
        let any = |&at: &usize| {
            let read = in_file(&files[at], pace, &mut |_, _, _| false);
            match read {
                Ok(_) => false,
                Err(Stop::Damaged | Stop::Failed(_)) => shows_keys(&files[at], pace),
                Err(Stop::Full | Stop::OutOfTime) => true,
            }
        };
        if !keyed.iter().any(any) {
            return KeyResolution::default();
        }
        found.keys.keyed = true;
        found.keys.unreadable += listing_unreadable;
        found.damaged = files.iter().map(|file| file.order).max();
        return found.tell(files);
    }
    keyed.sort_by_key(|&at| files[at].order);
    let covering = Covering::of(dir, files, &keyed, pace);
    let read = |covering| Found::read(files, &keyed, covering, as_of_received_ns, pace);
    let mut all = match read(&covering) {
        Ok(all) => all,
        Err(_) if pace.expired() => Found {
            keys: KeyResolution {
                keyed: true,
                out_of_time: true,
                ..KeyResolution::default()
            },
            ..Found::default()
        },
        Err(_) => read(&Covering::default()).unwrap_or_default(),
    };
    if !all.any && !all.keys.out_of_time {
        return KeyResolution::default();
    }
    all.keys.unreadable += found.keys.unreadable;
    all.damaged = all.damaged.max(found.damaged);
    for (order, end) in found.ends {
        // One that was covered since has no more to tell.
        if !(order.0 == 2 && covering.files.contains_key(&order.1)) {
            all.ends.entry(order).or_insert(end);
        }
    }
    all.tell(files)
}

/// The files of a stream, the number of those that could not be listed, and
/// what is known of their keys.
pub(crate) fn list_and_resolve(
    dir: &Path,
    as_of_received_ns: Option<u64>,
    pace: &Pacer,
) -> Result<(Vec<StoreFile>, usize, KeyResolution), FsError> {
    let listing = layout::list_for_query(dir, Some(pace))?;
    let unreadable = listing.unreadable;
    let mut files = scan::files(listing);
    let keys = resolve_for_files(dir, &mut files, unreadable, as_of_received_ns, pace);
    Ok((files, unreadable, keys))
}
