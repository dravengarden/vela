//! Offline scans. Index hints are necessary conditions only. No substring
//! test is sound for arbitrary escaped JSON keys or values.
mod catalog;
pub(crate) mod columns;
mod project;
mod streams;
pub mod views;
use super::{
    FsError,
    blocks::{Block, Blocks},
    discovery::{Opened, open_data_streams},
    layout, pruned_watermark_checked,
    scan::{MAX_OFFLINE_LINE_BYTES, read_bounded_line},
};
use crate::keys::Current;
pub use catalog::{Catalog, CatalogBuilder};
pub use columns::select::{Member, Rows};
pub use columns::{Cells, Decoded};
use std::io::Read;
use std::{
    io::{self, BufReader},
    path::Path,
};
pub use vela_compute::{EXHAUSTED, Limits, Pacer};
use vela_compute::{Engine, Output, PhysicalPlan, RowSlots};
use vela_core::{QuerySpec, Row};

/// `view` is one that has some of what the stream has no longer.
fn reasons(dir: &Path, unreadable: usize, from: u64, view: Option<&Path>) -> Vec<String> {
    let mut issues = vec![];
    if super::has_pull_gap(dir) {
        issues.push(super::PULL_GAP_REASON.into());
    }
    if unreadable > 0 {
        issues.push(format!("{unreadable} unreadable or damaged files"));
    }
    let missing = match view {
        Some(view) => views::uncovered(view),
        None => pruned_watermark_checked(dir).map_err(drop),
    };
    match missing {
        Ok(Some(t)) if from <= t => issues.push("requested range overlaps pruned data".into()),
        Err(()) => issues.push("unreadable retention watermark".into()),
        _ => {}
    }
    issues
}
/// Preserve the structural event name separately. A query row's code can
/// originate from an arbitrary legacy.code attribute.
pub fn visit_rows(
    dir: &Path,
    visit: impl FnMut(&Row, Option<&str>),
) -> Result<Vec<String>, FsError> {
    catalog(dir, 0, visit)
}
fn catalog(
    dir: &Path,
    lower: u64,
    mut visit: impl FnMut(&Row, Option<&str>),
) -> Result<Vec<String>, FsError> {
    history(dir, lower, &fast(), |row, event, _| visit(row, event))
}
fn decode_file(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    pace: &Pacer,
    wanted: impl Fn(usize, &Block) -> bool,
    visit: impl FnMut(Row, Option<String>, u64),
) -> bool {
    decode_file_keyed(path, meta, &Current::default(), pace, wanted, visit)
}

fn decode_file_keyed(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    current: &Current,
    pace: &Pacer,
    wanted: impl Fn(usize, &Block) -> bool,
    mut visit: impl FnMut(Row, Option<String>, u64),
) -> bool {
    let mut decoder = vela_core::LineDecoder::default();
    let mut read_at = |line_no: Option<u64>, s: &str| {
        if s.trim().is_empty() {
            return true;
        }
        let Some(line) = vela_core::classify(s) else {
            return false;
        };
        let (event, received) = match &line {
            vela_core::Line::Record(r) => (r.event_name.clone(), r.received_unix_nano / 1_000_000),
            vela_core::Line::Legacy(r) => (r.code.clone(), 0),
            _ => (None, 0),
        };
        if let Some(row) = decoder.accept(line) {
            if line_no.is_some_and(|line| !current.has_line(line, s)) {
                return true;
            }
            let t = if received == 0 { row.ts_ms } else { received };
            visit(row, event, t);
        }
        true
    };
    let ok = if let Some(blocks) = meta.and_then(|meta| meta.blocks.as_ref()) {
        scan_blocks(blocks, pace, wanted, &mut read_at)
    } else {
        scan(path, meta, pace, numbered(&mut read_at)).unwrap_or(false)
    };
    ok && decoder.unresolved() == 0
}
/// Shows `read` the lines of a file with their numbers.
fn numbered(mut read: impl FnMut(Option<u64>, &str) -> bool) -> impl FnMut(&str) -> bool {
    let mut next = 0;
    move |line| {
        let number = next;
        next += u64::from(!line.trim().is_empty());
        read(Some(number), line)
    }
}
/// Read those blocks that `wanted` accepts, with the number of each line unless
/// it is a definition from before. Returns whether all are intact.
fn scan_blocks(
    blocks: &Blocks,
    pace: &Pacer,
    wanted: impl Fn(usize, &Block) -> bool,
    mut visit: impl FnMut(Option<u64>, &str) -> bool,
) -> bool {
    let Ok(mut reader) = blocks.reader() else {
        return false;
    };
    let mut intact = true;
    for (number, block) in blocks.parts.iter().enumerate() {
        if !wanted(number, block) {
            continue;
        }
        if !pace.batch(block.stored_bytes()) {
            return false;
        }
        let Ok(text) = reader.read(number) else {
            intact = false;
            continue;
        };
        // They replace all that apply here, so older ones do no harm.
        for line in text.definitions {
            intact &= visit(None, line);
        }
        for (at, line) in text.lines.split_inclusive('\n').enumerate() {
            // Decoding takes most of the time.
            if at % 256 == 255 && !pace.batch(0) {
                return false;
            }
            intact &= visit(Some(block.first_line + at as u64), line);
        }
    }
    intact && pace.batch(0)
}
/// The windows of `p` that all records of `block` are in. `None` if only some
/// of them are in one, or in the wanted time.
fn windows(p: &PhysicalPlan, block: &Block, from_ms: u64, to_ms: u64) -> Option<u64> {
    if !block.within(from_ms, to_ms)? {
        return Some(0);
    }
    let mut windows = 0;
    for (i, &(from, to)) in p.logical.ranges.values().enumerate() {
        windows |= u64::from(block.within(from, to)?) << i;
    }
    Some(windows)
}
fn bounds(spec: &QuerySpec) -> (u64, u64) {
    (spec.from_ms.unwrap_or(0), spec.to_ms.unwrap_or(u64::MAX))
}
fn ordered<T: Send + Sync, R: Send>(
    chunk: &[T],
    map: impl Fn(&T) -> R + Sync,
    mut accept: impl FnMut(R),
) {
    std::thread::scope(|scope| {
        let tasks: Vec<_> = chunk[1..]
            .iter()
            .map(|item| scope.spawn(|| map(item)))
            .collect();
        accept(map(&chunk[0]));
        for task in tasks {
            accept(task.join().unwrap());
        }
    });
}
fn has_filters(spec: &QuerySpec) -> bool {
    spec.service.is_some()
        || spec.contains.is_some()
        || spec.min_level.is_some()
        || spec.code.is_some()
        || !spec.field_equals.is_empty()
        || spec.filter.is_some()
}

pub fn filtered_scan(
    dir: &Path,
    p: &PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<Output, FsError> {
    streams::reduce(p, pace, spec, |open| open(dir).map(Opened::of))
}

/// Share one reduction state, including Track and group admission, across services
/// in both `<data_dir>/logs/` and `<data_dir>/traces/`.
pub fn data_scan(
    dir: &Path,
    p: &PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<Output, FsError> {
    data_scan_signal(dir, super::SignalFilter::All, p, pace, spec)
}

/// As [`data_scan`], restricting discovery to a specific [`super::SignalFilter`].
pub fn data_scan_signal(
    dir: &Path,
    signal: super::SignalFilter,
    p: &PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<Output, FsError> {
    streams::reduce(p, pace, spec, |open| {
        open_data_streams(dir, signal, Some(pace), open)
    })
}

pub fn data_schema(
    dir: &Path,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<(Catalog, Vec<String>), FsError> {
    data_schema_signal(dir, super::SignalFilter::All, pace, spec)
}

pub fn data_schema_signal(
    dir: &Path,
    signal: super::SignalFilter,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<(Catalog, Vec<String>), FsError> {
    let mut fields = Catalog::default();
    let issues = super::visit_data_streams(dir, signal, Some(pace), |path| {
        let (catalog, issues) = filtered_schema(path, pace, spec)?;
        fields.merge(catalog);
        Ok(issues)
    })?;
    Ok((fields, issues))
}

pub fn schema(dir: &Path, pace: &Pacer) -> Result<(Catalog, Vec<String>), FsError> {
    filtered_schema(dir, pace, &QuerySpec::default())
}

pub fn filtered_schema(
    dir: &Path,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<(Catalog, Vec<String>), FsError> {
    let lower = spec.from_ms.unwrap_or(0);
    let upper = spec.to_ms.unwrap_or(u64::MAX);
    let time_only = !has_filters(spec);
    let observe = |catalog: &mut CatalogBuilder, row: &Row, event: Option<&str>| {
        if spec.matches(row) {
            catalog.observe(row, event);
        }
    };
    dir.read_dir()?;
    let listing = layout::list_paced(dir, Some(pace))?;
    let mut unreadable = listing.unreadable;
    let mut fields = Catalog::default();
    let workers = pace
        .limits
        .max_threads
        .min((pace.limits.max_memory_bytes / (8 << 20)).max(1));
    for chunk in listing.segments.chunks(workers) {
        if pace.expired() {
            break;
        }
        ordered(
            chunk,
            |(path, m)| {
                if !m.matches_query(spec) && m.is_trusted_for(path) {
                    return (Catalog::default(), true);
                }
                // Whole-segment catalogs cannot describe a subset of rows.
                if time_only
                    && lower <= m.min_ts_ms
                    && m.max_ts_ms <= upper
                    && let Some(c) = Catalog::load(path, m, pace)
                    && m.is_trusted_for(path)
                {
                    return (c, true);
                }
                let mut c = CatalogBuilder::default();
                let ok = decode_file(
                    path,
                    Some(m),
                    pace,
                    |_, _| true,
                    |r, e, _| {
                        observe(&mut c, &r, e.as_deref());
                    },
                );
                (c.finish(), ok)
            },
            |(c, ok)| {
                fields.merge(c);
                unreadable += usize::from(!ok && !pace.expired());
            },
        );
    }
    for path in listing.actives {
        if pace.expired() {
            break;
        }
        let mut c = CatalogBuilder::default();
        let ok = decode_file(
            &path,
            None,
            pace,
            |_, _| true,
            |r, e, _| {
                observe(&mut c, &r, e.as_deref());
            },
        );
        fields.merge(c.finish());
        unreadable += usize::from(!ok && !pace.expired());
    }
    Ok((fields, reasons(dir, unreadable, lower, None)))
}
pub fn history(
    dir: &Path,
    lower: u64,
    pace: &Pacer,
    visit: impl FnMut(&Row, Option<&str>, u64),
) -> Result<Vec<String>, FsError> {
    filtered_history(dir, lower, pace, &QuerySpec::default(), visit)
}

/// Directory slugs cannot exclude mixed-service streams. Prune sealed
/// segments only on verified metadata, leaving active records to the caller.
pub fn filtered_history(
    dir: &Path,
    lower: u64,
    pace: &Pacer,
    spec: &QuerySpec,
    visit: impl FnMut(&Row, Option<&str>, u64),
) -> Result<Vec<String>, FsError> {
    dir.read_dir()?;
    let listing = layout::list_for_query(dir, Some(pace))?;
    Ok(matching_history(
        dir,
        listing,
        lower,
        pace,
        spec,
        |_| true,
        visit,
    ))
}
fn matching_history(
    dir: &Path,
    listing: layout::Listing,
    lower: u64,
    pace: &Pacer,
    spec: &QuerySpec,
    wanted: impl Fn(&Block) -> bool + Sync,
    mut visit: impl FnMut(&Row, Option<&str>, u64),
) -> Vec<String> {
    let mut unreadable = listing.unreadable;
    let mut files = crate::scan::files(listing);
    let keys = crate::keys::resolve_for_files(dir, &mut files, unreadable, None, pace);
    // Which blocks of a segment to read. `None` is all of it.
    let mut segments = Vec::new();
    let mut actives = Vec::new();
    for file in files {
        if pace.expired() {
            break;
        }
        let Some(meta) = &file.meta else {
            actives.push(file);
            continue;
        };
        let Some(blocks) = &meta.blocks else {
            if meta.matches_query(spec) || !meta.is_trusted_for(&file.path) {
                segments.push((file, None));
            }
            continue;
        };
        let mut damaged = false;
        let mut keep = blocks.select(spec, Some(pace), &mut damaged);
        unreadable += usize::from(damaged);
        for (keep, block) in keep.iter_mut().zip(&blocks.parts) {
            *keep = *keep && wanted(block);
        }
        if keep.contains(&true) {
            segments.push((file, Some(keep)));
        }
    }
    let read = |(file, keep): &(crate::scan::StoreFile, Option<Vec<bool>>),
                visit: &mut dyn FnMut(Row, Option<String>, u64)| {
        let wanted = |number: usize, _: &Block| keep.as_ref().is_none_or(|keep| keep[number]);
        let meta = file.meta.as_ref();
        decode_file_keyed(&file.path, meta, &file.current, pace, wanted, visit)
    };
    let read = &read;
    let workers = pace
        .limits
        .max_threads
        .min((pace.limits.max_memory_bytes / (16 << 20)).max(1));
    for chunk in segments.chunks(workers) {
        if pace.expired() {
            break;
        }
        std::thread::scope(|scope| {
            let mut tasks = vec![];
            for file in &chunk[1..] {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let task = scope.spawn(move || {
                    let mut batch = Vec::new();
                    let mut size = 0;
                    let ok = read(file, &mut |r, e, t| {
                        size += 512 + crate::query::serialized_row_bytes(&r) * 4;
                        batch.push((r, e, t));
                        if size >= 131_072 {
                            let _ = tx.send(std::mem::take(&mut batch));
                            size = 0;
                        }
                    });
                    if !batch.is_empty() {
                        let _ = tx.send(batch);
                    }
                    ok
                });
                tasks.push((rx, task));
            }
            let ok = read(&chunk[0], &mut |r, e, t| visit(&r, e.as_deref(), t));
            unreadable += usize::from(!ok && !pace.expired());
            for (rx, task) in tasks {
                for batch in rx {
                    if pace.batch(0) {
                        for (r, e, t) in batch {
                            visit(&r, e.as_deref(), t);
                        }
                    }
                }
                unreadable += usize::from(!task.join().unwrap() && !pace.expired());
            }
        });
    }
    for file in actives {
        if pace.expired() {
            break;
        }
        let ok = read(&(file, None), &mut |r, e, t| visit(&r, e.as_deref(), t));
        unreadable += usize::from(!ok && !pace.expired());
    }
    let mut out = reasons(dir, unreadable, lower, None);
    for reason in keys.reasons() {
        if !out.contains(&reason) {
            out.push(reason);
        }
    }
    out
}
pub fn reference_scan(dir: &Path, p: &PhysicalPlan) -> Result<Output, FsError> {
    dir.read_dir()?;
    let mut engine = Engine::new(p);
    let mut slots = p.row();
    // The Row compatibility view combines legacy code and event name.
    // Preserve provenance for plans that read the structural field.
    if p.logical
        .plan
        .fields
        .values()
        .any(|b| b.attr == "event_name")
    {
        let issues = catalog(dir, from(p), |row, event| {
            slots.project(p, row, event);
            engine.push(row.ts_ms, &mut slots);
        })?;
        return Ok(engine.finish(issues));
    }
    let unreadable = crate::query::visit_files(dir, None, crate::Need::Nothing, &fast(), |row| {
        slots.project(p, row, None);
        engine.push(row.ts_ms, &mut slots);
    })?
    .unreadable;
    Ok(engine.finish(reasons(dir, unreadable, from(p), None)))
}
fn from(p: &PhysicalPlan) -> u64 {
    p.logical.ranges.values().map(|r| r.0).min().unwrap()
}

pub fn metered<R: Read>(reader: R, pace: &Pacer, charge_bytes: bool) -> impl Read {
    Meter(reader, pace, charge_bytes)
}
pub(crate) fn bounded(path: &Path, max: usize, pace: Option<&Pacer>) -> io::Result<Vec<u8>> {
    let Some(pace) = pace else {
        return crate::fs_security::read_regular_file_bounded(path, max);
    };
    let f = crate::fs_security::open_regular_file_read(path)?;
    let mut data = Vec::new();
    let mut block = vec![0; 65536];
    let mut reader = Meter(f.take(max as u64 + 1), pace, true);
    loop {
        let n = reader.read(&mut block)?;
        if n == 0 {
            return Ok(data);
        }
        if data.len() + n > max {
            return Err(io::Error::other("compute file exceeds bound"));
        }
        data.extend_from_slice(&block[..n]);
    }
}
struct Meter<'a, R>(R, &'a Pacer, bool);
impl<R: Read> Read for Meter<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.1.expired() {
            return Err(io::Error::other(vela_compute::EXHAUSTED));
        }
        let size = buf.len().min(65536);
        let n = self.0.read(&mut buf[..size])?;
        if !self.1.batch(if self.2 { n } else { 0 }) {
            return Err(io::Error::other(vela_compute::EXHAUSTED));
        }
        Ok(n)
    }
}
fn lines(
    reader: impl Read,
    active: bool,
    expected: Option<u64>,
    mut visit: impl FnMut(&str) -> bool,
) -> io::Result<bool> {
    let mut reader = BufReader::with_capacity(65536, reader);
    let mut buf = vec![];
    let mut ok = true;
    let mut total = 0;
    while let Some((n, long)) = read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES)? {
        total += n as u64;
        if long {
            ok = false;
            continue;
        }
        if active && buf.last() != Some(&b'\n') {
            return Ok(ok && expected.is_none());
        }
        if let Ok(s) = std::str::from_utf8(&buf) {
            ok &= visit(s);
        } else {
            ok = false;
        }
    }
    Ok(ok && expected.is_none_or(|v| v == total))
}
fn scan(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    pace: &Pacer,
    visit: impl FnMut(&str) -> bool,
) -> io::Result<bool> {
    if let Some(m) = meta {
        let trusted = m.is_trusted_for(path);
        let text = if trusted {
            m.sealed_text(path)?
        } else {
            crate::col::file::unverified_text(path)?
        };
        Ok(lines(Meter(text, pace, false), false, None, visit)? && trusted)
    } else {
        let (file, len) = layout::open_active_bounded(path)?;
        lines(Meter(file, pace, true), true, len, visit)
    }
}
/// One thread without a limit.
#[must_use]
pub fn fast() -> Pacer {
    Pacer::new(
        vela_compute::Limits {
            profile: Some("performance".into()),
            max_threads: Some(1),
            ..Default::default()
        }
        .resolve()
        .unwrap(),
        false,
    )
}
pub fn optimized_scan(dir: &Path, p: &PhysicalPlan) -> Result<Output, FsError> {
    limited_scan(dir, p, &fast())
}
/// Which records to project.
#[derive(Clone, Copy)]
struct Scope<'a> {
    spec: &'a QuerySpec,
    /// `spec` has more than a time.
    filters: bool,
    /// [`push_counts`] has accounted for the blocks that it can.
    counted: bool,
}
impl Scope<'_> {
    /// Whether a block has to be read. `current` tells whether all its records are.
    fn includes(self, p: &PhysicalPlan, block: &Block, current: bool) -> bool {
        let (from_ms, to_ms) = bounds(self.spec);
        block.within(from_ms, to_ms) != Some(false)
            && p.intersects(block.min_ts_ms, block.max_ts_ms)
            && !(self.counted && current && windows(p, block, from_ms, to_ms).is_some())
    }
}

/// Pushes records into the state of a plan.
struct Reduce<'e, 'a>(&'e mut Engine<'a>);
impl columns::Push for Reduce<'_, '_> {
    fn one(&mut self, ts_ms: u64, row: &mut RowSlots) {
        self.0.push(ts_ms, row);
    }
    fn counts(&self) -> bool {
        self.0.ignores_time()
    }
    fn many(&mut self, ts_ms: u64, row: &mut RowSlots, count: u64) {
        self.0.push_many(ts_ms, row, count);
    }
}
/// Hands every record on.
struct Forward<F>(F);
impl<F: FnMut(u64, &mut RowSlots)> columns::Push for Forward<F> {
    fn one(&mut self, ts_ms: u64, row: &mut RowSlots) {
        (self.0)(ts_ms, row);
    }
    fn many(&mut self, ts_ms: u64, row: &mut RowSlots, count: u64) {
        for _ in 0..count {
            (self.0)(ts_ms, &mut row.clone());
        }
    }
}

/// Projects the matching records of one file, line by line.
enum ByLine<'a> {
    /// Only the time has to match.
    Projected(project::Projection<'a>),
    Filtered(Box<vela_core::LineDecoder>, RowSlots),
}
impl<'a> ByLine<'a> {
    fn new(p: &'a PhysicalPlan, what: Scope<'_>) -> Self {
        if what.filters {
            Self::Filtered(Box::default(), p.row())
        } else {
            Self::Projected(project::Projection::new(p))
        }
    }
    fn line(
        &mut self,
        line: &str,
        p: &PhysicalPlan,
        spec: &QuerySpec,
        push: &mut impl columns::Push,
    ) -> bool {
        match self {
            Self::Projected(projection) => projection.line(line, &mut |t, slots| {
                let (from_ms, to_ms) = bounds(spec);
                if (from_ms..=to_ms).contains(&t) {
                    push.one(t, slots);
                }
            }),
            Self::Filtered(decoder, slots) => {
                if line.trim().is_empty() {
                    return true;
                }
                let Some(line) = vela_core::classify(line) else {
                    return false;
                };
                let event = match &line {
                    vela_core::Line::Record(record) => record.event_name.clone(),
                    vela_core::Line::Legacy(row) => row.code.clone(),
                    _ => None,
                };
                if let Some(row) = decoder.accept(line)
                    && spec.matches(&row)
                {
                    slots.project(p, &row, event.as_deref());
                    push.one(row.ts_ms, slots);
                }
                true
            }
        }
    }
    /// Whether every record had its definition.
    fn finish(&self) -> bool {
        match self {
            Self::Projected(_) => true,
            Self::Filtered(decoder, _) => decoder.unresolved() == 0,
        }
    }
}

/// One file, and which of its blocks can have matching records.
/// Returns whether all that had to be read was intact.
fn project_file(
    from: &streams::Source<'_>,
    p: &PhysicalPlan,
    pace: &Pacer,
    what: Scope<'_>,
    push: &mut impl columns::Push,
) -> bool {
    let streams::Source {
        path,
        meta,
        current,
        ..
    } = *from;
    let spec = what.spec;
    if let Some(m) = meta
        && !what.filters
    {
        let out_of_range = spec.from_ms.is_some_and(|lo| m.max_ts_ms < lo)
            || spec.to_ms.is_some_and(|hi| m.min_ts_ms > hi);
        // Reading a column tells as much as the catalog, and costs less.
        let by_line = m.blocks.is_none();
        if (out_of_range
            || !p.intersects(m.min_ts_ms, m.max_ts_ms)
            || (by_line
                && p.track.is_none()
                && p.predicate.as_ref().is_some_and(|v| !v.tests.is_empty())
                && Catalog::load(path, m, pace).is_some_and(|c| c.excludes(p))))
            && (m.blocks.is_some() || m.is_trusted_for(path))
        {
            return true;
        }
    }
    let mut lines = ByLine::new(p, what);
    let Some(blocks) = meta.and_then(|m| m.blocks.as_ref()) else {
        let read = |number: Option<u64>, line: &str| {
            number.is_some_and(|number| !current.has_line(number, line))
                || lines.line(line, p, spec, push)
        };
        return scan(path, meta, pace, numbered(read)).unwrap_or(false) && lines.finish();
    };
    let mut wanted: Vec<bool> = blocks
        .parts
        .iter()
        .enumerate()
        .map(|(number, block)| {
            from.wants(number) && what.includes(p, block, current.has_all(blocks, number))
        })
        .collect();
    let mut intact = true;
    if let Some(mut columns) = columns::Columnar::new(blocks, current, p, spec) {
        // All blocks in their order, as it can matter. Once lines have to be
        // decoded, the rest is too.
        for (number, wanted) in wanted.iter_mut().enumerate() {
            if !*wanted {
                continue;
            }
            match columns.block(number, pace, push) {
                Ok(Some(())) => {}
                Ok(None) => break,
                Err(_) if pace.expired() => return false,
                Err(_) => intact = false,
            }
            *wanted = false;
        }
    }
    let read = |number: Option<u64>, line: &str| {
        number.is_some_and(|number| !current.has_line(number, line))
            || lines.line(line, p, spec, push)
    };
    let all = !wanted.contains(&true) || scan_blocks(blocks, pace, |n, _| wanted[n], read);
    intact && all && lines.finish()
}
pub fn limited_scan(dir: &Path, p: &PhysicalPlan, pace: &Pacer) -> Result<Output, FsError> {
    limited_scan_range(dir, p, pace, None, None)
}
pub fn limited_scan_range(
    dir: &Path,
    p: &PhysicalPlan,
    pace: &Pacer,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
) -> Result<Output, FsError> {
    let spec = QuerySpec {
        from_ms,
        to_ms,
        ..QuerySpec::default()
    };
    filtered_scan(dir, p, pace, &spec)
}

/// Physical offsets are in uncompressed bytes, unchanged by segment sealing.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Position {
    pub generation: u64,
    pub epoch: Option<String>,
    pub start_byte: u64,
    pub end_byte: u64,
    pub last_ordinal: u64,
    #[serde(default)]
    pub marker_byte: u64,
}
/// Stream committed canonical rows with file-local definitions. Strict mode is
/// for forwarding, where an uncommitted active tail must never escape.
pub fn visit_committed(
    dir: &Path,
    from: u64,
    strict: bool,
    pace: &Pacer,
    visit: impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> Result<Vec<String>, FsError> {
    visit_committed_matching(dir, from, strict, None, pace, visit)
}

/// Like [`visit_committed`], optionally leaving out sealed records that cannot
/// match `spec`. Positions need not have their bytes then.
pub fn visit_committed_matching(
    dir: &Path,
    from: u64,
    strict: bool,
    spec: Option<&QuerySpec>,
    pace: &Pacer,
    visit: impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> Result<Vec<String>, FsError> {
    visit_committed_fenced(dir, from, strict, spec, None, !strict, pace, visit)
}

/// Stream committed canonical records with optional `vela.key` latest-wins resolution
/// fenced at `as_of_received_ns`.
#[allow(clippy::too_many_arguments)]
pub fn visit_committed_fenced(
    dir: &Path,
    from: u64,
    strict: bool,
    spec: Option<&QuerySpec>,
    as_of_received_ns: Option<u64>,
    dedup_keys: bool,
    pace: &Pacer,
    mut visit: impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> Result<Vec<String>, FsError> {
    visit_committed_stream(
        dir,
        from,
        strict,
        spec,
        as_of_received_ns,
        dedup_keys,
        pace,
        |pos, rec, def| {
            visit(pos, rec, def);
            std::ops::ControlFlow::Continue(())
        },
    )
}

/// What takes the records of a stream, in their order.
pub trait Visitor {
    fn record(
        &mut self,
        at: &Position,
        record: &vela_core::LogRecord,
        definition: Option<&vela_core::Definition>,
    ) -> std::ops::ControlFlow<()>;

    /// Takes the records of a block from its columns, if that is enough. The
    /// positions of records after it are not right then.
    fn rows(&mut self, _: &mut Rows<'_>) -> io::Result<Took> {
        Ok(Took::Nothing)
    }
    /// Whether [`Self::rows`] ever takes something.
    fn takes_rows(&self) -> bool {
        false
    }
}

/// What a [`Visitor`] took of a block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Took {
    /// All that it wants.
    All,
    /// It wants the records of the rows that are left.
    Nothing,
    /// It needs no more of the stream.
    Enough,
}

struct ByRecord<F>(F);
impl<F> Visitor for ByRecord<F>
where
    F: FnMut(
        &Position,
        &vela_core::LogRecord,
        Option<&vela_core::Definition>,
    ) -> std::ops::ControlFlow<()>,
{
    fn record(
        &mut self,
        at: &Position,
        record: &vela_core::LogRecord,
        definition: Option<&vela_core::Definition>,
    ) -> std::ops::ControlFlow<()> {
        (self.0)(at, record, definition)
    }
}

/// Like [`visit_committed_fenced`], allowing the callback to stop the scan early via
/// [`std::ops::ControlFlow::Break`] (e.g. SQL `LIMIT` or cursor close).
#[allow(clippy::too_many_arguments)]
pub fn visit_committed_stream(
    dir: &Path,
    from: u64,
    strict: bool,
    spec: Option<&QuerySpec>,
    as_of_received_ns: Option<u64>,
    dedup_keys: bool,
    pace: &Pacer,
    visit: impl FnMut(
        &Position,
        &vela_core::LogRecord,
        Option<&vela_core::Definition>,
    ) -> std::ops::ControlFlow<()>,
) -> Result<Vec<String>, FsError> {
    let mut visit = ByRecord(visit);
    visit_stream(
        dir,
        from,
        strict,
        spec,
        as_of_received_ns,
        dedup_keys,
        pace,
        &mut visit,
    )
}

/// The latest committed records of a stream that can match `spec`, for a
/// visitor that may take them by columns.
pub fn visit_committed_rows(
    dir: &Path,
    from: u64,
    spec: &QuerySpec,
    pace: &Pacer,
    visit: &mut impl Visitor,
) -> Result<Vec<String>, FsError> {
    visit_stream(dir, from, false, Some(spec), None, true, pace, visit)
}

#[allow(clippy::too_many_arguments)]
fn visit_stream(
    dir: &Path,
    from: u64,
    strict: bool,
    spec: Option<&QuerySpec>,
    as_of_received_ns: Option<u64>,
    dedup_keys: bool,
    pace: &Pacer,
    visit: &mut impl Visitor,
) -> Result<Vec<String>, FsError> {
    let pinned = Pinned::list(dir, spec.is_some(), as_of_received_ns, dedup_keys, pace)?;
    pinned.read(from, strict, spec, pace, visit)
}

/// The files of a stream and which of their records are current, for several
/// scans that have to agree on it.
#[derive(Debug)]
pub struct Pinned {
    dir: std::path::PathBuf,
    /// Oldest first.
    files: Vec<crate::scan::StoreFile>,
    unreadable: usize,
    keys: crate::keys::KeyResolution,
}

impl Pinned {
    pub fn open(dir: &Path, pace: &Pacer) -> Result<Self, FsError> {
        Self::list(dir, true, None, true, pace)
    }
    /// See [`crate::keys::KeyResolution::is_unkeyed`].
    #[must_use]
    pub fn is_unkeyed(&self) -> bool {
        self.keys.is_unkeyed()
    }
    /// As [`visit_committed_rows`].
    pub fn visit(
        &self,
        from: u64,
        spec: &QuerySpec,
        pace: &Pacer,
        visit: &mut impl Visitor,
    ) -> Result<Vec<String>, FsError> {
        self.read(from, false, Some(spec), pace, visit)
    }

    fn list(
        dir: &Path,
        with_blocks: bool,
        as_of_received_ns: Option<u64>,
        dedup_keys: bool,
        pace: &Pacer,
    ) -> Result<Self, FsError> {
        let listing = if with_blocks {
            layout::list_for_query(dir, Some(pace))?
        } else {
            layout::list_paced(dir, Some(pace))?
        };
        let unreadable = listing.unreadable;
        let mut files = crate::scan::files(listing);
        files.sort_by_key(|file| (generation(&file.path), file.order));
        let keys = if dedup_keys {
            crate::keys::resolve_for_files(dir, &mut files, unreadable, as_of_received_ns, pace)
        } else {
            crate::keys::KeyResolution::default()
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            files,
            unreadable,
            keys,
        })
    }

    fn read(
        &self,
        from: u64,
        strict: bool,
        spec: Option<&QuerySpec>,
        pace: &Pacer,
        visit: &mut impl Visitor,
    ) -> Result<Vec<String>, FsError> {
        let (dir, keys) = (&*self.dir, &self.keys);
        let mut bad = self.unreadable;
        let mut stopped = false;
        for file in &self.files {
            if stopped || pace.expired() {
                break;
            }
            let mut path = file.path.clone();
            let mut meta = file.meta.clone();
            let current = &file.current;
            let gen_num = generation(&path).unwrap_or(0);
            if let Some(spec) = spec {
                if meta.is_none()
                    && !path.exists()
                    && let Some((sealed, index)) = layout::sealed_since(&path, Some(pace))
                {
                    (path, meta) = (sealed, Some(index));
                }
                if let Some(blocks) = meta.as_ref().and_then(|meta| meta.blocks.clone()) {
                    let mut damaged = false;
                    let keep = blocks.select(spec, Some(pace), &mut damaged);
                    bad += usize::from(damaged);
                    if !keep.contains(&true) {
                        continue;
                    }
                    if let Some(records) = blocks.records_in_columns() {
                        let wanted = Wanted {
                            keep,
                            records,
                            test: crate::LinePrefilter::from_query(spec).rows,
                        };
                        let ok = visit_columns(
                            &blocks,
                            &wanted,
                            gen_num,
                            current,
                            pace,
                            &mut stopped,
                            visit,
                        );
                        if !stopped {
                            bad += usize::from(!ok && !pace.expired());
                        }
                        continue;
                    }
                    // All of it is read by its own index.
                    meta = layout::read_index(dir, gen_num, Some(pace));
                    if meta.is_none() {
                        bad += 1;
                        continue;
                    }
                } else if let Some(m) = &meta
                    && m.is_trusted_for(&path)
                    && !m.matches_query(spec)
                {
                    continue;
                }
            }
            let ok = visit_file_keyed(
                &path,
                meta.as_ref(),
                gen_num,
                current,
                strict,
                pace,
                &mut stopped,
                visit,
            );
            if stopped || pace.expired() {
                break;
            }
            bad += usize::from(!ok?);
        }
        let mut reasons = reasons(dir, bad, from, None);
        for reason in keys.reasons() {
            if !reasons.contains(&reason) {
                reasons.push(reason);
            }
        }
        pace.report(&mut reasons);
        Ok(reasons)
    }
}

fn generation(path: &Path) -> Option<u64> {
    views::generation(path)
}

/// What to read of a columnar segment.
struct Wanted {
    keep: Vec<bool>,
    /// In each block.
    records: Vec<usize>,
    test: crate::col::file::RowTest,
}

/// As [`visit_file`], but only those records that may be wanted. Returns
/// `false` if a block that was needed is damaged.
#[allow(clippy::too_many_arguments)]
fn visit_columns(
    blocks: &Blocks,
    wanted: &Wanted,
    generation: u64,
    current: &Current,
    pace: &Pacer,
    stopped: &mut bool,
    visit: &mut impl Visitor,
) -> bool {
    use vela_core::Line;
    let Ok(mut reader) = blocks.reader() else {
        return false;
    };
    let mut pos = Position {
        marker_byte: 0,
        generation,
        epoch: None,
        start_byte: 0,
        end_byte: 0,
        last_ordinal: 0,
    };
    let mut defs = std::collections::BTreeMap::new();
    // The ordinal that the first record of the block has, or would have.
    let mut first = 0_u64;
    let last = wanted.keep.iter().rposition(|&keep| keep).unwrap_or(0);
    for (number, &records) in wanted.records.iter().enumerate().take(last + 1) {
        if !pace.batch(0) {
            return false;
        }
        let mut selection = None;
        if visit.takes_rows() && wanted.keep[number] {
            let (columns, test) = (&mut reader.columns, &wanted.test);
            let Ok(rows) = Rows::of(blocks, number, current, columns, test, pace) else {
                return false;
            };
            if let Some(mut rows) = rows {
                match visit.rows(&mut rows) {
                    Ok(Took::All) => continue,
                    Ok(Took::Nothing) => selection = rows.rest(),
                    Ok(Took::Enough) => {
                        *stopped = true;
                        return true;
                    }
                    Err(_) => return false,
                }
            }
        }
        // An epoch starts the count again, so each has to be seen.
        let mut epochs = Vec::new();
        let Ok(marks) = reader.marks(number) else {
            return false;
        };
        for (before, mark) in marks {
            if let Some(Line::Epoch(epoch, start)) = vela_core::classify(&mark) {
                epochs.push((before as u64, epoch, start));
            }
        }
        let mut epochs = epochs.into_iter().peekable();
        // Records before the current epoch in this block.
        let mut skipped = 0;
        if wanted.keep[number] {
            let Ok(text) = reader.read_filtered(number, Some(&wanted.test), selection) else {
                return false;
            };
            if text.reset {
                defs.clear();
            }
            for line in text.definitions {
                if let Some(Line::Definition(id, def)) = vela_core::classify(line) {
                    defs.insert(id, def);
                }
            }
            let block_first_line = blocks.parts[number].first_line;
            let mut others = 0;
            for (at, line) in text.lines.lines().enumerate() {
                let at = text.numbers.as_ref().map_or(at, |all| all[at] as usize);
                if at % 256 == 255 && !pace.batch(0) {
                    return false;
                }
                let record = match vela_core::classify(line) {
                    Some(Line::Record(record)) => record,
                    Some(Line::Legacy(row)) => {
                        vela_core::LogRecord::from_row(&row, row.ts_ms.saturating_mul(1_000_000))
                    }
                    Some(Line::Definition(id, def)) => {
                        defs.insert(id, def);
                        others += 1;
                        continue;
                    }
                    Some(_) => {
                        others += 1;
                        continue;
                    }
                    None if line.trim().is_empty() => {
                        others += 1;
                        continue;
                    }
                    None => return false,
                };
                let row = (at - others) as u64;
                while let Some((before, epoch, start)) = epochs.next_if(|next| next.0 <= row) {
                    (skipped, first) = (before, start);
                    pos.epoch = Some(epoch);
                }
                let Some(ordinal) = first.checked_add(row - skipped) else {
                    return false;
                };
                pos.last_ordinal = ordinal;
                let def = record.res.and_then(|id| defs.get(&id));
                if record.res.is_some() && def.is_none() {
                    return false;
                }
                let line_no = block_first_line + at as u64;
                let keyed = || vela_core::extract_vela_key_map(&record.attributes).is_some();
                if !current.has(line_no, keyed) {
                    continue;
                }
                if visit.record(&pos, &record, def).is_break() {
                    *stopped = true;
                    return true;
                }
            }
        }
        for (before, epoch, start) in epochs {
            (skipped, first) = (before, start);
            pos.epoch = Some(epoch);
        }
        let Some(next) = first.checked_add(records as u64 - skipped) else {
            return false;
        };
        first = next;
    }
    true
}

/// Read one generation in ordinal order. Returns `false` when it is damaged.
#[allow(clippy::too_many_arguments)]
fn visit_file_keyed(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    generation: u64,
    current: &Current,
    strict: bool,
    pace: &Pacer,
    stopped: &mut bool,
    visit: &mut impl Visitor,
) -> Result<bool, FsError> {
    use vela_core::Line;
    let mut pos = Position {
        marker_byte: 0,
        generation,
        epoch: None,
        start_byte: 0,
        end_byte: 0,
        last_ordinal: 0,
    };
    let mut defs = std::collections::BTreeMap::new();
    let mut ordinal = 0;
    let mut line_no: u64 = 0;
    let mut read = |s: &str| -> std::ops::ControlFlow<(), bool> {
        pos.start_byte = pos.end_byte;
        pos.end_byte += s.len() as u64;
        if s.trim().is_empty() {
            return std::ops::ControlFlow::Continue(true);
        }
        let this_line = line_no;
        line_no += 1;
        let rec = match vela_core::classify(s) {
            Some(Line::Definition(id, d)) => {
                if defs.len() >= vela_core::MAX_FILE_DEFS {
                    return std::ops::ControlFlow::Continue(false);
                }
                defs.insert(id, d);
                return std::ops::ControlFlow::Continue(true);
            }
            Some(Line::Epoch(epoch, start)) => {
                pos.marker_byte = pos.start_byte;
                pos.epoch = Some(epoch);
                ordinal = start;
                return std::ops::ControlFlow::Continue(true);
            }
            Some(Line::UnknownKind) => return std::ops::ControlFlow::Continue(true),
            Some(Line::Legacy(r)) => {
                vela_core::LogRecord::from_row(&r, r.ts_ms.saturating_mul(1_000_000))
            }
            Some(Line::Record(r)) => r,
            None => return std::ops::ControlFlow::Continue(false),
        };
        pos.last_ordinal = ordinal;
        let Some(next) = ordinal.checked_add(1) else {
            return std::ops::ControlFlow::Continue(false);
        };
        ordinal = next;
        let def = rec.res.and_then(|id| defs.get(&id));
        if rec.res.is_some() && def.is_none() {
            return std::ops::ControlFlow::Continue(false);
        }
        let keyed = || vela_core::extract_vela_key_map(&rec.attributes).is_some();
        if !current.has(this_line, keyed) {
            return std::ops::ControlFlow::Continue(true);
        }
        if visit.record(&pos, &rec, def).is_break() {
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(true)
    };
    Ok(if let Some(m) = meta {
        m.is_trusted_for(path)
            && lines_cancellable(
                Meter(m.sealed_text(path)?, pace, false),
                false,
                Some(m.raw_bytes),
                &mut read,
                stopped,
            )?
    } else {
        let (file, len) = layout::open_active_bounded(path)?;
        if strict && len.is_none() {
            false
        } else {
            lines_cancellable(Meter(file, pace, true), true, len, &mut read, stopped)?
        }
    })
}

fn lines_cancellable(
    reader: impl Read,
    active: bool,
    expected: Option<u64>,
    mut visit: impl FnMut(&str) -> std::ops::ControlFlow<(), bool>,
    stopped: &mut bool,
) -> io::Result<bool> {
    let mut reader = BufReader::with_capacity(65536, reader);
    let mut buf = vec![];
    let mut ok = true;
    let mut total = 0;
    while !*stopped {
        let Some((n, long)) = read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES)?
        else {
            break;
        };
        total += n as u64;
        if long {
            ok = false;
            continue;
        }
        if active && buf.last() != Some(&b'\n') {
            return Ok(ok && expected.is_none());
        }
        if let Ok(s) = std::str::from_utf8(&buf) {
            match visit(s) {
                std::ops::ControlFlow::Continue(line_ok) => ok &= line_ok,
                std::ops::ControlFlow::Break(()) => {
                    *stopped = true;
                    break;
                }
            }
        } else {
            ok = false;
        }
    }
    Ok(ok && (*stopped || expected.is_none_or(|v| v == total)))
}
