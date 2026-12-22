//! One-record-per-key (`vela.key`) latest-wins resolution within a stream.
//!
//! Within a single stream directory, when multiple records share the same non-empty
//! string `attributes["vela.key"]` (up to [`vela_core::MAX_VELA_KEY_BYTES`]), readers
//! see only the latest record ordered by physical stream write position
//! `(file_order, line)` — never by event timestamp — so historical corrections
//! supersede older facts even when timestamps stay equal or move earlier, and never
//! ghost-reappear behind narrower filter predicates.
//!
//! Fast path: when every sealed segment footer proves `"vela.key"` is absent (all
//! block path directories complete and none mention `"vela.key"`) and no active
//! generation's committed prefix contains `"vela.key"`, returns [`KeyResolution::Unkeyed`]
//! with zero extra decoding or memory.

use crate::blocks::Blocks;
use crate::scan::{self, MAX_OFFLINE_LINE_BYTES, StoreFile, read_bounded_line};
use crate::{FsError, SegmentMeta, compute, layout};
use memchr::memmem;
use std::collections::HashMap;
use std::io::{BufReader, Read};
use std::path::Path;
use vela_compute::Pacer;
use vela_core::{Line, MAX_VELA_KEY_BYTES, VELA_KEY_ATTR, classify};

/// Physical record position within a stream: `(file_order, line_index)`.
/// Monotonically increases with generation number and line position inside each file.
pub type KeyPos = ((u8, u64), u64);

/// Result of resolving `vela.key` winners across a pinned stream listing.
#[derive(Debug, Default)]
pub enum KeyResolution {
    /// Proven absent across every segment and active file in the listing.
    #[default]
    Unkeyed,
    /// At least one file may contain `vela.key` records (or was unreadable during check).
    Resolved(KeyIndex),
}

impl KeyResolution {
    /// Returns `true` if no `vela.key` deduplication is needed for this listing.
    #[must_use]
    pub fn is_unkeyed(&self) -> bool {
        matches!(self, Self::Unkeyed)
    }

    /// Whether a record at `(file_order, line)` with optional `key` is admitted.
    #[must_use]
    pub fn admit(&self, file_order: (u8, u64), line: u64, key: Option<&str>) -> bool {
        match self {
            Self::Unkeyed => true,
            Self::Resolved(idx) => idx.admit(file_order, line, key),
        }
    }

    /// Extra coverage gap reasons introduced by incomplete key resolution.
    #[must_use]
    pub fn reasons(&self) -> Vec<String> {
        match self {
            Self::Unkeyed => Vec::new(),
            Self::Resolved(idx) => idx.reasons(),
        }
    }

    /// Whether winner resolution encountered unreadable files, time limits, or key-map overflow.
    #[must_use]
    pub fn incomplete(&self) -> bool {
        match self {
            Self::Unkeyed => false,
            Self::Resolved(idx) => idx.incomplete(),
        }
    }

    /// Count of unreadable files observed during winner resolution.
    #[must_use]
    pub fn unreadable(&self) -> usize {
        match self {
            Self::Unkeyed => 0,
            Self::Resolved(idx) => idx.unreadable,
        }
    }

    /// Whether winner resolution hit the time limit.
    #[must_use]
    pub fn out_of_time(&self) -> bool {
        match self {
            Self::Unkeyed => false,
            Self::Resolved(idx) => idx.out_of_time,
        }
    }
}

/// Resolved latest position per `vela.key` across a stream.
#[derive(Debug, Default)]
pub struct KeyIndex {
    winners: HashMap<Box<str>, KeyPos>,
    /// Highest `file_order` that could not be fully read while resolving winners.
    /// Keyed records from older or equal generations (`file_order <= unreadable_max_order`)
    /// cannot be proven current and are conservatively suppressed.
    unreadable_max_order: Option<(u8, u64)>,
    unreadable: usize,
    out_of_time: bool,
    budget_exceeded: bool,
    mem_bytes: usize,
}

impl KeyIndex {
    /// Whether a record at `(file_order, line)` with optional `vela.key` should be emitted.
    #[must_use]
    pub fn admit(&self, file_order: (u8, u64), line: u64, key: Option<&str>) -> bool {
        let Some(k) = key.filter(|s| !s.is_empty() && s.len() <= MAX_VELA_KEY_BYTES) else {
            return true;
        };
        if self.budget_exceeded || self.out_of_time {
            return false;
        }
        if self
            .unreadable_max_order
            .is_some_and(|bad| file_order <= bad)
        {
            return false;
        }
        self.winners.get(k) == Some(&(file_order, line))
    }

    #[must_use]
    pub fn incomplete(&self) -> bool {
        self.unreadable > 0 || self.out_of_time || self.budget_exceeded
    }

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

    fn note_unreadable(&mut self, order: (u8, u64)) {
        self.unreadable += 1;
        self.unreadable_max_order = Some(
            self.unreadable_max_order
                .map_or(order, |prev| prev.max(order)),
        );
    }

    fn record_key(&mut self, key: &str, pos: KeyPos, mem_cap: usize) -> bool {
        if let Some(existing) = self.winners.get_mut(key) {
            if pos > *existing {
                *existing = pos;
            }
            return true;
        }
        let entry_bytes = key.len() + size_of::<Box<str>>() + size_of::<KeyPos>() + 32;
        if self.mem_bytes.saturating_add(entry_bytes) > mem_cap {
            self.budget_exceeded = true;
            return false;
        }
        self.mem_bytes = self.mem_bytes.saturating_add(entry_bytes);
        self.winners.insert(key.into(), pos);
        true
    }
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
    let (mut reader, _expected) = match layout::open_active_bounded(path) {
        Ok(opened) => opened,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if let Some((_, meta)) = layout::sealed_since(path, Some(pace)) {
                return Ok(segment_may_have_key(&meta));
            }
            return Err(err);
        }
        Err(err) => return Err(err),
    };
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

/// Extract a valid `vela.key` and `received_unix_nano` from a classified record line.
fn extract_line_key(line: &str, as_of_received_ns: Option<u64>) -> Result<Option<String>, ()> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let Some(parsed) = classify(trimmed) else {
        return Err(());
    };
    match parsed {
        Line::Definition(..) | Line::Epoch(..) | Line::UnknownKind => Ok(None),
        Line::Record(rec) => {
            if as_of_received_ns.is_some_and(|cut| rec.received_unix_nano > cut) {
                return Ok(None);
            }
            Ok(rec
                .attributes
                .get(VELA_KEY_ATTR)
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty() && s.len() <= MAX_VELA_KEY_BYTES)
                .map(str::to_owned))
        }
        Line::Legacy(row) => Ok(row
            .fields
            .get(VELA_KEY_ATTR)
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty() && s.len() <= MAX_VELA_KEY_BYTES)
            .map(str::to_owned)),
    }
}

/// Scan one `VLC1` segment for `vela.key` winners.
fn scan_segment_keys(
    blocks: &Blocks,
    order: (u8, u64),
    as_of_received_ns: Option<u64>,
    pace: &Pacer,
    mem_cap: usize,
    index: &mut KeyIndex,
) {
    let Ok(mut reader) = blocks.reader() else {
        index.note_unreadable(order);
        return;
    };
    for (num, block) in blocks.parts.iter().enumerate() {
        if index.budget_exceeded {
            return;
        }
        if pace.expired() {
            index.out_of_time = true;
            return;
        }
        if !blocks.columns.block_may_contain_path(num, VELA_KEY_ATTR) {
            continue;
        }
        if !pace.batch(block.stored_bytes()) {
            index.out_of_time = true;
            return;
        }
        let Ok(text) = reader.read(num) else {
            index.note_unreadable(order);
            return;
        };
        let mut damaged = false;
        for (at, line) in text.lines.lines().enumerate() {
            if line.is_empty() {
                continue;
            }
            if at % 256 == 255 && !pace.batch(0) {
                index.out_of_time = true;
                return;
            }
            if !line.contains("\"vela.key\"") {
                continue;
            }
            match extract_line_key(line, as_of_received_ns) {
                Ok(Some(k)) => {
                    let pos = (order, block.first_line + at as u64);
                    if !index.record_key(&k, pos, mem_cap) {
                        return;
                    }
                }
                Ok(None) => {}
                Err(()) => damaged = true,
            }
        }
        if damaged {
            index.note_unreadable(order);
            return;
        }
    }
}

/// Scan a non-block (legacy `.jsonl.zst` or unblocked) sealed segment for `vela.key` winners.
fn scan_unblocked_segment_keys(
    path: &Path,
    meta: &SegmentMeta,
    order: (u8, u64),
    as_of_received_ns: Option<u64>,
    pace: &Pacer,
    mem_cap: usize,
    index: &mut KeyIndex,
) {
    let trusted = meta.is_trusted_for(path);
    let text = if trusted {
        meta.sealed_text(path)
    } else {
        crate::col::file::unverified_text(path)
    };
    let Ok(text) = text else {
        index.note_unreadable(order);
        return;
    };
    let mut reader = BufReader::with_capacity(64 * 1024, compute::metered(text, pace, false));
    let mut buf = Vec::with_capacity(4096);
    let mut line_no: u64 = 0;
    let mut damaged = !trusted;
    loop {
        if index.budget_exceeded {
            return;
        }
        if line_no.is_multiple_of(256) && !pace.batch(0) {
            index.out_of_time = true;
            return;
        }
        match read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES) {
            Ok(None) => break,
            Ok(Some((_, long))) => {
                if long {
                    damaged = true;
                    continue;
                }
                let Ok(raw_line) = std::str::from_utf8(&buf) else {
                    damaged = true;
                    continue;
                };
                let line = raw_line.trim_end_matches(['\r', '\n']);
                if line.is_empty() {
                    continue;
                }
                if line.contains("\"vela.key\"") {
                    match extract_line_key(line, as_of_received_ns) {
                        Ok(Some(k)) => {
                            if !index.record_key(&k, (order, line_no), mem_cap) {
                                return;
                            }
                        }
                        Ok(None) => {}
                        Err(()) => damaged = true,
                    }
                }
                line_no += 1;
            }
            Err(_) => {
                if pace.expired() {
                    index.out_of_time = true;
                } else {
                    index.note_unreadable(order);
                }
                return;
            }
        }
    }
    if damaged {
        index.note_unreadable(order);
    }
}

/// Scan one active NDJSON file's committed prefix for `vela.key` winners (`reader_group` safe).
fn scan_active_keys(
    path: &Path,
    order: (u8, u64),
    as_of_received_ns: Option<u64>,
    pace: &Pacer,
    mem_cap: usize,
    index: &mut KeyIndex,
) {
    let (file, expected) = match layout::open_active_bounded(path) {
        Ok(opened) => opened,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if let Some((sealed_path, meta)) = layout::sealed_since(path, Some(pace)) {
                if let Some(blocks) = &meta.blocks {
                    scan_segment_keys(blocks, order, as_of_received_ns, pace, mem_cap, index);
                } else {
                    scan_unblocked_segment_keys(
                        &sealed_path,
                        &meta,
                        order,
                        as_of_received_ns,
                        pace,
                        mem_cap,
                        index,
                    );
                }
                return;
            }
            index.note_unreadable(order);
            return;
        }
        Err(_) => {
            index.note_unreadable(order);
            return;
        }
    };
    let mut reader = BufReader::with_capacity(64 * 1024, compute::metered(file, pace, true));
    let mut raw = Vec::with_capacity(4096);
    let mut line_no: u64 = 0;
    let mut total_read: u64 = 0;
    let mut damaged = false;
    loop {
        if index.budget_exceeded {
            return;
        }
        if line_no.is_multiple_of(256) && !pace.batch(0) {
            index.out_of_time = true;
            return;
        }
        match read_bounded_line(&mut reader, &mut raw, MAX_OFFLINE_LINE_BYTES) {
            Ok(None) => break,
            Ok(Some((n, long))) => {
                total_read += n as u64;
                if long {
                    damaged = true;
                    continue;
                }
                if raw.last() != Some(&b'\n') {
                    // Trailing uncommitted partial line when no `.len` sidecar exists.
                    if expected.is_some() {
                        damaged = true;
                    }
                    break;
                }
                let slice = raw.strip_suffix(b"\n").unwrap_or(&raw);
                let slice = slice.strip_suffix(b"\r").unwrap_or(slice);
                let Ok(line) = std::str::from_utf8(slice) else {
                    damaged = true;
                    continue;
                };
                if line.is_empty() {
                    continue;
                }
                if line.contains("\"vela.key\"") {
                    match extract_line_key(line, as_of_received_ns) {
                        Ok(Some(k)) => {
                            if !index.record_key(&k, (order, line_no), mem_cap) {
                                return;
                            }
                        }
                        Ok(None) => {}
                        Err(()) => damaged = true,
                    }
                }
                line_no += 1;
            }
            Err(_) => {
                if pace.expired() {
                    index.out_of_time = true;
                } else {
                    index.note_unreadable(order);
                }
                return;
            }
        }
    }
    if expected.is_some_and(|e| e != total_read) {
        damaged = true;
    }
    if damaged {
        index.note_unreadable(order);
    }
}

/// Resolve `vela.key` winners over an already-listed set of store files.
///
/// Both caller and winner resolution MUST use the exact same [`StoreFile`] slice so
/// committed files and generations match 1:1.
pub(crate) fn resolve_for_files(
    files: &[StoreFile],
    listing_unreadable: usize,
    as_of_received_ns: Option<u64>,
    pace: &Pacer,
) -> KeyResolution {
    // Pass 0: check whether ANY segment or active file may contain `"vela.key"`.
    let mut candidates: Vec<usize> = Vec::new();
    let mut fast_unreadable: Vec<(u8, u64)> = Vec::new();
    for (idx, file) in files.iter().enumerate() {
        if let Some(meta) = &file.meta {
            if segment_may_have_key(meta) {
                candidates.push(idx);
            }
        } else {
            match active_may_have_key(&file.path, pace) {
                Ok(true) => candidates.push(idx),
                Ok(false) => {}
                Err(_) => fast_unreadable.push(file.order),
            }
        }
    }
    if candidates.is_empty() && fast_unreadable.is_empty() {
        return KeyResolution::Unkeyed;
    }

    let mem_cap = (pace.limits.max_memory_bytes / 4).max(1024 * 1024);
    let mut index = KeyIndex::default();
    if listing_unreadable > 0 {
        // An unlisted/unreadable file could hold a newer update to any key; be conservative.
        if let Some(max_ord) = files.iter().map(|f| f.order).max() {
            index.unreadable_max_order = Some(max_ord);
        }
        index.unreadable = listing_unreadable;
    }
    for ord in fast_unreadable {
        index.note_unreadable(ord);
    }
    for idx in candidates {
        if index.budget_exceeded || index.out_of_time {
            break;
        }
        let file = &files[idx];
        if let Some(meta) = &file.meta {
            if let Some(blocks) = &meta.blocks {
                scan_segment_keys(
                    blocks,
                    file.order,
                    as_of_received_ns,
                    pace,
                    mem_cap,
                    &mut index,
                );
            } else {
                scan_unblocked_segment_keys(
                    &file.path,
                    meta,
                    file.order,
                    as_of_received_ns,
                    pace,
                    mem_cap,
                    &mut index,
                );
            }
        } else {
            scan_active_keys(
                &file.path,
                file.order,
                as_of_received_ns,
                pace,
                mem_cap,
                &mut index,
            );
        }
    }
    if index.winners.is_empty() && !index.out_of_time && !index.budget_exceeded {
        return KeyResolution::Unkeyed;
    }
    KeyResolution::Resolved(index)
}

/// Resolve `vela.key` winners directly for a stream directory, returning the pinned
/// file list alongside the resolution so readers scan the exact same snapshot.
pub(crate) fn list_and_resolve(
    dir: &Path,
    as_of_received_ns: Option<u64>,
    pace: &Pacer,
) -> Result<(Vec<StoreFile>, usize, KeyResolution), FsError> {
    let listing = layout::list_for_query(dir, Some(pace))?;
    let unreadable = listing.unreadable;
    let files = scan::files(listing);
    let keys = resolve_for_files(&files, unreadable, as_of_received_ns, pace);
    Ok((files, unreadable, keys))
}

/// Public helper for canonical record readers to resolve `vela.key` winners within a
/// stream directory fenced at `as_of_received_ns`.
pub fn resolve_stream_keys(
    dir: &Path,
    as_of_received_ns: Option<u64>,
    pace: &Pacer,
) -> Result<KeyResolution, FsError> {
    let (_, _, keys) = list_and_resolve(dir, as_of_received_ns, pace)?;
    Ok(keys)
}
