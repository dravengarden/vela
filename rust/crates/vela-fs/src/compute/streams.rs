//! One reduction of the files of all streams, with several threads.
//!
//! The files are in the order of the streams and of their age. Partial states
//! are merged in this order, so that the answer does not depend on threads.
use super::columns::{self, Columnar};
use super::{Reduce, Scope, bounds, from, has_filters, project_file, reasons, views, windows};
use crate::blocks::Blocks;
use crate::discovery::Opened;
use crate::{FsError, SegmentMeta, layout};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::{ControlFlow, Range};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_compute::pool::{Pool, Speed, with_pool};
use vela_compute::{Engine, Output, Pacer, PhysicalPlan, RowSlots};
use vela_core::QuerySpec;

/// For bytes of columns, as they are stored.
static SPEED: Speed = Speed::new(5_000);
/// Decoding lines takes that many times as long, for each compressed byte, and
/// for each one of an active file.
const COMPRESSED_LINES: u64 = 16;
const LINES: u64 = 2;
/// The bytes of columns that are worth a partial state of their own.
const UNIT: u64 = 64 * 1024;
/// A pool learns of this much work at once, to know how many threads are worth it.
const HELD: u64 = 64 * UNIT;
/// The memory of indexes that units can hold before they go to the pool.
const INDEXES: usize = 8 << 20;
/// What a thread needs besides a partial state.
const BUFFERS: usize = 6 << 20;

struct File {
    /// Its place in the listing of its stream.
    number: usize,
    path: PathBuf,
    meta: Option<SegmentMeta>,
    /// Which blocks can have matching records, if there are blocks.
    keep: Vec<bool>,
}
impl File {
    fn blocks(&self) -> Option<&Blocks> {
        self.meta.as_ref()?.blocks.as_deref()
    }
    fn source(&self, blocks: Range<usize>) -> Source<'_> {
        Source {
            path: &self.path,
            meta: self.meta.as_ref(),
            keep: &self.keep,
            blocks,
        }
    }
    fn whole(&self) -> Source<'_> {
        self.source(0..self.keep.len())
    }
    /// Parts of a segment that are worth a thread, with their weights.
    fn units(&self, p: &PhysicalPlan, what: Scope<'_>, counts: bool) -> Vec<(u64, Range<usize>)> {
        let all = 0..self.keep.len();
        let stored = self.meta.as_ref().map_or(0, |meta| meta.compressed_bytes);
        let Some((blocks, columns)) = self
            .blocks()
            .and_then(|blocks| Some((blocks, Columnar::new(blocks, p, what.spec)?)))
        else {
            return vec![(stored.saturating_mul(COMPRESSED_LINES), all)];
        };
        let mut units = Vec::new();
        let (mut start, mut weight) = (0, 0);
        for (number, block) in blocks.parts.iter().enumerate() {
            if self.keep[number] && what.includes(p, block) {
                weight += columns.weight(number, counts);
            }
            if weight >= UNIT {
                units.push((std::mem::take(&mut weight), start..number + 1));
                start = number + 1;
            }
        }
        match units.last_mut() {
            // Records can match in blocks that have none of the columns.
            Some((_, last)) if weight == 0 => last.end = all.end,
            _ => units.push((weight, start..all.end)),
        }
        units
    }
}

/// What to read of a file.
pub(super) struct Source<'a> {
    pub(super) path: &'a Path,
    pub(super) meta: Option<&'a SegmentMeta>,
    keep: &'a [bool],
    blocks: Range<usize>,
}
impl<'a> Source<'a> {
    /// All blocks of a segment that `keep` has.
    pub(super) fn new(path: &'a Path, meta: &'a SegmentMeta, keep: &'a [bool]) -> Self {
        Self {
            path,
            meta: Some(meta),
            keep,
            blocks: 0..keep.len(),
        }
    }
    pub(super) fn wants(&self, block: usize) -> bool {
        self.blocks.contains(&block) && self.keep[block]
    }
}

/// Can a plan use the counts by service and level instead of the records?
fn uses_counts(p: &PhysicalPlan, engine: &Engine<'_>) -> bool {
    engine.ignores_time()
        && p.logical
            .plan
            .fields
            .values()
            .all(|b| b.attr == "service" || b.attr == "level")
}
/// Push all records of those blocks whose counts suffice.
fn push_counts(
    segments: &[(PathBuf, SegmentMeta)],
    p: &PhysicalPlan,
    spec: &QuerySpec,
    engine: &mut Engine<'_>,
) {
    let (from_ms, to_ms) = bounds(spec);
    let mut slots = p.row();
    for blocks in segments.iter().filter_map(|(_, m)| m.blocks.as_ref()) {
        let mut counts = std::collections::BTreeMap::new();
        for block in &blocks.parts {
            if let Some(windows) = windows(p, block, from_ms, to_ms).filter(|&w| w != 0) {
                for &(service, level, n) in &block.counts {
                    let service = &blocks.services()[service as usize];
                    counts
                        .entry((windows, service, level))
                        .or_insert((block.min_ts_ms, 0))
                        .1 += n;
                }
            }
        }
        // Materialize each service and level once, in the same order as
        // the counts, with the time of its first contributing block.
        for ((_, service, level), (ts_ms, n)) in counts {
            let mut row = vela_core::LogRecord::default().into_row(None);
            row.service.clone_from(service);
            row.level = level;
            row.ts_ms = ts_ms;
            if spec.matches(&row) {
                slots.project(p, &row, None);
                engine.push_many(row.ts_ms, &mut slots, n);
            }
        }
    }
}

/// The files of a stream that have to be read.
struct Stream<'s> {
    segments: Vec<File>,
    actives: Vec<File>,
    what: Scope<'s>,
    /// Files that were not listed, and the numbers of those with a damaged index.
    unlisted: usize,
    damaged: BTreeSet<usize>,
    history: History,
}
/// What a view has added to the files of a stream.
#[derive(Default)]
struct History {
    view: Option<PathBuf>,
    reasons: Vec<String>,
}
impl<'s> Stream<'s> {
    /// Accounts for all that the index of a block tells.
    fn list(
        dir: &Path,
        p: &PhysicalPlan,
        pace: &Pacer,
        spec: &'s QuerySpec,
        engine: &mut Engine<'_>,
    ) -> Result<Self, FsError> {
        dir.read_dir()?;
        let mut listing = layout::list_for_query(dir, Some(pace))?;
        let store_files =
            crate::scan::files_from_parts(listing.segments.clone(), listing.actives.clone());
        let keys = crate::keys::resolve_for_files(&store_files, listing.unreadable, None, pace);
        if !keys.is_unkeyed() {
            // Keyed stream: bypass views and metadata-count shortcuts, and reduce only
            // winning `(file_order, line)` records so superseded versions never count.
            let mut damaged = BTreeSet::new();
            let filters = has_filters(spec);
            for (fidx, file) in store_files.iter().enumerate() {
                if pace.expired() {
                    break;
                }
                let intact = reduce_keyed_file(file, p, spec, filters, &keys, pace, engine);
                if !intact && !pace.expired() {
                    damaged.insert(fidx);
                }
            }
            return Ok(Self {
                segments: Vec::new(),
                actives: Vec::new(),
                what: Scope {
                    spec,
                    filters,
                    counted: false,
                },
                unlisted: listing.unreadable,
                damaged,
                history: History {
                    view: None,
                    reasons: keys.reasons(),
                },
            });
        }
        // A condition on anything but service, level and time needs the records.
        let counted = uses_counts(p, engine)
            && spec.contains.is_none()
            && spec.code.is_none()
            && spec.field_equals.is_empty()
            && spec.filter.is_none();
        let history = History::of(dir, &mut listing, p, pace, spec, engine, counted)?;
        if counted {
            push_counts(&listing.segments, p, spec, engine);
        }
        let what = Scope {
            spec,
            filters: has_filters(spec),
            counted,
        };
        let mut damaged = BTreeSet::new();
        let mut segments = Vec::new();
        for (number, (path, meta)) in listing.segments.into_iter().enumerate() {
            if pace.expired() {
                break;
            }
            let mut keep = Vec::new();
            if let Some(blocks) = &meta.blocks {
                if what.filters {
                    let mut broken = false;
                    keep = blocks.select(spec, Some(pace), &mut broken);
                    if broken {
                        damaged.insert(number);
                    }
                } else {
                    keep = vec![true; blocks.parts.len()];
                }
                let mut parts = blocks.parts.iter().zip(&keep);
                if !parts.any(|(block, keep)| *keep && what.includes(p, block)) {
                    continue;
                }
            } else if what.filters && !meta.matches_query(spec) && meta.is_trusted_for(&path) {
                continue;
            }
            segments.push(File {
                number,
                path,
                meta: Some(meta),
                keep,
            });
        }
        let active = |(number, path)| File {
            number,
            path,
            meta: None,
            keep: vec![],
        };
        Ok(Self {
            segments,
            actives: (usize::MAX / 2..)
                .zip(listing.actives)
                .map(active)
                .collect(),
            what,
            unlisted: listing.unreadable,
            damaged,
            history,
        })
    }
}

impl History {
    /// Account for what a view of the stream has, and take it off the listing.
    fn of(
        dir: &Path,
        listing: &mut layout::Listing,
        p: &PhysicalPlan,
        pace: &Pacer,
        spec: &QuerySpec,
        engine: &mut Engine<'_>,
        counted: bool,
    ) -> Result<Self, FsError> {
        let Some(view) = views::Chosen::find(dir, p, engine, spec) else {
            return Ok(Self::default());
        };
        let mut present: BTreeSet<u64> = listing
            .segments
            .iter()
            .map(|(path, _)| path)
            .chain(&listing.actives)
            .filter_map(|path| views::generation(path))
            .collect();
        // One that went away since is in the listing, and one that is new is not.
        present.extend(layout::store_names(dir)?.into_iter().map(|(n, _)| n));
        let segments: BTreeMap<u64, &SegmentMeta> = listing
            .segments
            .iter()
            .filter_map(|(path, meta)| Some((views::generation(path)?, meta)))
            .collect();
        let stream = views::Listed {
            segments,
            present,
            history_only: counted,
        };
        let used = view.push(p, spec, pace, engine, &stream);
        listing.unreadable += used.damaged;
        listing.segments.retain(|(path, _)| {
            views::generation(path).is_none_or(|n| !used.generations.contains(&n))
        });
        Ok(Self {
            view: Some(view.dir()),
            reasons: used.reasons,
        })
    }
}

/// Reduce a single file of a keyed stream (`vela.key` present), admitting only winning
/// `(file.order, line_no)` records before projecting into `engine`.
fn reduce_keyed_file(
    file: &crate::scan::StoreFile,
    p: &PhysicalPlan,
    spec: &QuerySpec,
    filters: bool,
    keys: &crate::keys::KeyResolution,
    pace: &Pacer,
    engine: &mut Engine<'_>,
) -> bool {
    struct KeyedState<'a> {
        projection: super::project::Projection<'a>,
        decoder: vela_core::LineDecoder,
    }
    impl<'a> KeyedState<'a> {
        fn new(p: &'a PhysicalPlan) -> Self {
            Self {
                projection: super::project::Projection::new(p),
                decoder: vela_core::LineDecoder::default(),
            }
        }
        #[allow(clippy::too_many_arguments)]
        fn line(
            &mut self,
            line: &str,
            file_order: (u8, u64),
            line_no: u64,
            spec: &QuerySpec,
            filters: bool,
            keys: &crate::keys::KeyResolution,
            engine: &mut Engine<'_>,
        ) -> bool {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                return true;
            }
            let Some(parsed) = vela_core::classify(trimmed) else {
                return false;
            };
            let is_def = matches!(
                parsed,
                vela_core::Line::Definition(..)
                    | vela_core::Line::Epoch(..)
                    | vela_core::Line::UnknownKind
            );
            if is_def {
                let _ = self.decoder.accept(parsed);
                return self.projection.line(trimmed, &mut |_, _| {});
            }
            let key = match &parsed {
                vela_core::Line::Record(rec) => {
                    vela_core::extract_vela_key_map(&rec.attributes).map(str::to_owned)
                }
                vela_core::Line::Legacy(row) => {
                    vela_core::extract_vela_key(&row.fields).map(str::to_owned)
                }
                _ => None,
            };
            let row = self.decoder.accept(parsed);
            if !keys.admit(file_order, line_no, key.as_deref()) {
                return true;
            }
            if filters
                && let Some(row) = &row
                && !spec.matches(row)
            {
                return true;
            }
            let (from_ms, to_ms) = super::bounds(spec);
            self.projection.line(trimmed, &mut |t, slots| {
                if (from_ms..=to_ms).contains(&t) {
                    engine.push(t, slots);
                }
            })
        }
    }

    let mut state = KeyedState::new(p);
    if let Some(meta) = &file.meta {
        if let Some(blocks) = &meta.blocks {
            let Ok(mut reader) = blocks.reader() else {
                return false;
            };
            let mut intact = true;
            for (num, block) in blocks.parts.iter().enumerate() {
                if !pace.batch(block.stored_bytes()) {
                    return false;
                }
                let Ok(text) = reader.read(num) else {
                    intact = false;
                    continue;
                };
                if text.reset {
                    state = KeyedState::new(p);
                }
                for def in text.definitions {
                    intact &= state.line(def, file.order, 0, spec, filters, keys, engine);
                }
                for (at, line) in text.lines.lines().enumerate() {
                    if line.is_empty() {
                        continue;
                    }
                    if at % 256 == 255 && !pace.batch(0) {
                        return false;
                    }
                    intact &= state.line(
                        line,
                        file.order,
                        block.first_line + at as u64,
                        spec,
                        filters,
                        keys,
                        engine,
                    );
                }
            }
            return intact && state.decoder.unresolved() == 0;
        }
        let mut line_no: u64 = 0;
        let ok = super::scan(&file.path, Some(meta), pace, |line| {
            if line.trim().is_empty() {
                return true;
            }
            let cur = line_no;
            line_no += 1;
            state.line(line, file.order, cur, spec, filters, keys, engine)
        })
        .unwrap_or(false);
        return ok && state.decoder.unresolved() == 0;
    }
    let mut line_no: u64 = 0;
    let ok = super::scan(&file.path, None, pace, |line| {
        if line.trim().is_empty() {
            return true;
        }
        let cur = line_no;
        line_no += 1;
        state.line(line, file.order, cur, spec, filters, keys, engine)
    })
    .unwrap_or(false);
    ok && state.decoder.unresolved() == 0
}

/// Project an active file. Returns whether it was intact.
fn project_active(
    file: &File,
    p: &PhysicalPlan,
    pace: &Pacer,
    what: Scope<'_>,
    push: &mut impl columns::Push,
) -> bool {
    // It may have been sealed after it was listed, and is not counted then.
    let what = Scope {
        counted: false,
        ..what
    };
    let sealed = match file.path.symlink_metadata() {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            layout::sealed_since(&file.path, Some(pace))
        }
        _ => None,
    };
    let Some((path, meta)) = sealed else {
        return project_file(&file.whole(), p, pace, what, push);
    };
    let keep = meta.blocks.as_ref();
    let file = File {
        number: file.number,
        keep: keep.map_or_else(Vec::new, |blocks| vec![true; blocks.parts.len()]),
        path,
        meta: Some(meta),
    };
    project_file(&file.whole(), p, pace, what, push)
}

/// Part of the files that make up one reduction.
struct Unit<'s> {
    stream: usize,
    file: Arc<File>,
    /// `None` for an active file.
    blocks: Option<Range<usize>>,
    what: Scope<'s>,
}
struct Partial<'a> {
    engine: Engine<'a>,
    /// The stream and the file, if it was not intact.
    damaged: Option<(usize, usize)>,
}

/// What is known of a stream once its files are on their way.
pub(super) struct Pending {
    dir: PathBuf,
    stream: usize,
    unlisted: usize,
    history: History,
}

struct Reduction<'r, 'a> {
    p: &'a PhysicalPlan,
    pace: &'r Pacer,
    spec: &'r QuerySpec,
    engine: Engine<'a>,
    /// The number of streams so far, and their files that are not intact.
    streams: usize,
    damaged: BTreeSet<(usize, usize)>,
    /// Units for the pool with their weights, and the sum of these.
    held: Vec<(u64, Unit<'r>)>,
    weight: u64,
    /// The memory of the indexes that they hold.
    indexes: usize,
}

/// Open streams with `discover` and reduce the records of all of them.
pub(super) fn reduce(
    p: &PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
    discover: impl FnOnce(
        &mut dyn FnMut(&Path) -> Result<Pending, FsError>,
    ) -> Result<Opened<Pending>, FsError>,
) -> Result<Output, FsError> {
    let mut all = Reduction {
        p,
        pace,
        spec,
        engine: Engine::new(p),
        streams: 0,
        damaged: BTreeSet::new(),
        held: vec![],
        weight: 0,
        indexes: 0,
    };
    let limits = &pace.limits;
    let state = p.logical.state_bytes;
    let partials = limits.max_memory_bytes.saturating_sub(state) / state.max(BUFFERS);
    let opened = if !all.engine.mergeable() {
        let threads = limits.max_threads.min(1 + partials);
        discover(&mut |dir| all.in_order(dir, threads))?
    } else if limits.max_threads < 2 || partials < 2 {
        discover(&mut |dir| all.alone(dir))?
    } else {
        let window = partials.min(limits.max_threads * 3);
        with_pool(
            limits.max_threads.min(window),
            window,
            &SPEED,
            || (),
            |(), unit: Unit<'_>| {
                let mut engine = Engine::new(p);
                let push = &mut Reduce(&mut engine);
                let intact = match unit.blocks {
                    Some(blocks) => {
                        project_file(&unit.file.source(blocks), p, pace, unit.what, push)
                    }
                    None => project_active(&unit.file, p, pace, unit.what, push),
                };
                let damaged = !intact && !pace.expired();
                Partial {
                    engine,
                    damaged: damaged.then_some((unit.stream, unit.file.number)),
                }
            },
            |pool| {
                let opened = discover(&mut |dir| all.with(dir, pool))?;
                all.release(pool);
                let _ = pool.drain(&mut |partial| all.accept(partial));
                Ok::<_, FsError>(opened)
            },
        )?
    };
    let lower = spec.from_ms.unwrap_or(0).max(from(p));
    let mut issues = opened.issues(|stream| {
        let files = (stream.stream, 0)..=(stream.stream, usize::MAX);
        let damaged = stream.unlisted + all.damaged.range(files).count();
        let history = &stream.history;
        let mut issues = reasons(&stream.dir, damaged, lower, history.view.as_deref());
        issues.extend(history.reasons.iter().cloned());
        issues
    });
    pace.report(&mut issues);
    Ok(all.engine.finish(issues))
}

impl<'r, 'a> Reduction<'r, 'a> {
    fn list(&mut self, dir: &Path) -> Result<(Pending, Stream<'r>), FsError> {
        let mut stream = Stream::list(dir, self.p, self.pace, self.spec, &mut self.engine)?;
        let number = self.streams;
        self.streams += 1;
        let damaged = stream.damaged.iter().map(|&file| (number, file));
        self.damaged.extend(damaged);
        let pending = Pending {
            dir: dir.to_path_buf(),
            stream: number,
            unlisted: stream.unlisted,
            history: std::mem::take(&mut stream.history),
        };
        Ok((pending, stream))
    }

    fn intact(&mut self, stream: &Pending, file: &File, intact: bool) {
        if !intact && !self.pace.expired() {
            self.damaged.insert((stream.stream, file.number));
        }
    }

    /// Reduce a stream with this thread.
    fn alone(&mut self, dir: &Path) -> Result<Pending, FsError> {
        let (pending, stream) = self.list(dir)?;
        for file in &stream.segments {
            if self.pace.expired() {
                break;
            }
            let push = &mut Reduce(&mut self.engine);
            let intact = project_file(&file.whole(), self.p, self.pace, stream.what, push);
            self.intact(&pending, file, intact);
        }
        self.actives(&pending, &stream);
        Ok(pending)
    }
    fn actives(&mut self, pending: &Pending, stream: &Stream<'_>) {
        for file in &stream.actives {
            if self.pace.expired() {
                break;
            }
            let push = &mut Reduce(&mut self.engine);
            let intact = project_active(file, self.p, self.pace, stream.what, push);
            self.intact(pending, file, intact);
        }
    }

    /// Hand the files of a stream to a pool.
    fn with(
        &mut self,
        dir: &Path,
        pool: &mut Pool<'_, Unit<'r>, Partial<'a>>,
    ) -> Result<Pending, FsError> {
        let (pending, listed) = self.list(dir)?;
        let what = listed.what;
        let counts = self.engine.ignores_time();
        for file in listed.segments {
            let units = file.units(self.p, what, counts);
            let file = Arc::new(file);
            for (weight, blocks) in units {
                let file = file.clone();
                self.hold(pool, pending.stream, weight, file, Some(blocks), what);
            }
        }
        for file in listed.actives {
            let len = file.path.symlink_metadata().map_or(0, |meta| meta.len());
            let weight = len.saturating_mul(LINES);
            self.hold(pool, pending.stream, weight, Arc::new(file), None, what);
        }
        Ok(pending)
    }
    fn hold(
        &mut self,
        pool: &mut Pool<'_, Unit<'r>, Partial<'a>>,
        stream: usize,
        weight: u64,
        file: Arc<File>,
        blocks: Option<Range<usize>>,
        what: Scope<'r>,
    ) {
        // The units of a file follow each other.
        let held = self.held.last();
        if !held.is_some_and(|(_, unit)| Arc::ptr_eq(&unit.file, &file)) {
            self.indexes += file.blocks().map_or(0, Blocks::size);
        }
        let unit = Unit {
            stream,
            file,
            blocks,
            what,
        };
        self.held.push((weight, unit));
        self.weight = self.weight.saturating_add(weight);
        if self.weight >= HELD || self.held.len() >= 1024 || self.indexes >= INDEXES {
            self.release(pool);
        }
    }
    fn release(&mut self, pool: &mut Pool<'_, Unit<'r>, Partial<'a>>) {
        pool.expect(std::mem::take(&mut self.weight));
        self.indexes = 0;
        for (weight, unit) in std::mem::take(&mut self.held) {
            if self.pace.expired() {
                break;
            }
            let _ = pool.push(weight, unit, &mut |partial| self.accept(partial));
        }
    }
    fn accept(&mut self, partial: Partial<'a>) -> ControlFlow<()> {
        self.damaged.extend(partial.damaged);
        self.engine.append(partial.engine);
        ControlFlow::Continue(())
    }

    /// Reduce a stream whose records have to come in their order. Ordered,
    /// bounded projected batches preserve even floating point fold order and
    /// Track admission. The caller is one of the scanning threads.
    fn in_order(&mut self, dir: &Path, threads: usize) -> Result<Pending, FsError> {
        let (pending, stream) = self.list(dir)?;
        let (p, pace, what) = (self.p, self.pace, stream.what);
        for chunk in stream.segments.chunks(threads) {
            if pace.expired() {
                break;
            }
            std::thread::scope(|scope| {
                let mut others = vec![];
                for file in &chunk[1..] {
                    let (tx, rx) = std::sync::mpsc::sync_channel(1);
                    let task = scope.spawn(move || {
                        let mut batch = Batch::default();
                        let mut forward = super::Forward(|t, row: &mut RowSlots| {
                            if let Some(full) = batch.add(t, row) {
                                let _ = tx.send(full);
                            }
                        });
                        let intact = project_file(&file.whole(), p, pace, what, &mut forward);
                        if !batch.rows.is_empty() {
                            let _ = tx.send(batch.rows);
                        }
                        intact
                    });
                    others.push((file, rx, task));
                }
                let push = &mut Reduce(&mut self.engine);
                let intact = project_file(&chunk[0].whole(), p, pace, what, push);
                self.intact(&pending, &chunk[0], intact);
                for (file, rx, task) in others {
                    for batch in rx {
                        if pace.batch(0) {
                            for (t, mut row) in batch {
                                self.engine.push(t, &mut row);
                            }
                        }
                    }
                    let intact = task.join().unwrap_or(false);
                    self.intact(&pending, file, intact);
                }
            });
        }
        self.actives(&pending, &stream);
        Ok(pending)
    }
}

/// Projected records on their way to another thread.
#[derive(Default)]
struct Batch {
    rows: Vec<(u64, RowSlots)>,
    size: usize,
}
impl Batch {
    const SIZE: usize = 128 * 1024;
    /// Returns the batch if it is full.
    fn add(&mut self, t: u64, row: &RowSlots) -> Option<Vec<(u64, RowSlots)>> {
        let text = row.0.iter().map(|slot| match slot {
            vela_compute::Scalar::String(text) => text.len(),
            _ => 0,
        });
        self.size += 24 + row.0.len() * 40 + text.sum::<usize>();
        self.rows.push((t, row.clone()));
        (self.size >= Self::SIZE).then(|| {
            self.size = 0;
            std::mem::take(&mut self.rows)
        })
    }
}
