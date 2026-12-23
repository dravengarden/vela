//! Views of a stream: its records by the fields that a view keeps, and how many
//! there are of each kind in each step of time.
//!
//! `views/<key>/` belongs to one definition, and `<key>` follows from it:
//! - `view.json` — the definition, and up to when removed records are missing
//! - `<first>-<last>-<min>-<max>-<replaced>.view` — the generations `first..=last`,
//!   whose records are from the times `min..=max`, without those that `replaced`
//!   stands for, as they had a later record with the same `vela.key`
//! - `<n>.none` — generation `n` has too many kinds of records to be worth it, or
//!   its part was old enough to go before its segment
//!
//! A part is made of a sealed segment, which never changes, so late records need
//! no rule: they are in a later generation. A part outlives its segment and is
//! kept as long as the view says. A query takes each generation either from a
//! part or from its records, never from both.
//!
//! A later record can replace one that has a `vela.key`. As long as the segment is
//! there, a part is only used if it was made without exactly the records that are
//! replaced by now, and the owner makes it again, at the latest right before the
//! segment is removed. After that nobody knows the key any more: a record that comes
//! then is another one.

mod part;
mod table;

use part::{Cell, Rows};
pub use part::{Measure, Sum, Table, Wanted};
pub use table::{Kept, Known, known};

use super::streams::Source;
use super::{Forward, Scope, bounds, project_file};
use crate::fs_security::{self, EvidenceAccess};
use crate::keys::{self, Current};
use crate::scan::StoreFile;
use crate::{FsError, SegmentMeta, layout, store};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use vela_compute::{
    Binding, CheckedLogicalPlan, Engine, Op, Pacer, PhysicalPlan, PlanV1, Policy, Reducer,
    RowSlots, Summary, Type,
};
use vela_core::{QuerySpec, Severity};

const DIR: &str = "views";
const STATE: &str = "view.json";
const PART: &str = ".view";
const NONE: &str = ".none";
/// Of the files, and of how records become rows. Another one is another view.
const VERSION: u32 = 2;
/// This many parts without segments become one.
const MERGE: usize = 32;
/// And as long as they are no larger than this together.
const MERGED_BYTES: u64 = 1 << 20;
/// Bounds of the distribution of one measure.
const MAX_BOUNDS: usize = 128;
/// Parts of segments with keys are compared with the records that are replaced by now
/// this often. In between, segments are read whose parts no longer fit.
const COMPARE_MS: u64 = 60 * 60 * 1000;
/// A part that was merged is left for queries that have already seen its name.
const GRACE_MS: u64 = 10 * 60 * 1000;

/// What a view keeps, and for how long.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct View {
    pub name: String,
    /// As a plan names them. A plan can use them in any way.
    pub fields: Vec<String>,
    /// Numbers whose sum, extremes and distribution are kept, with the bounds
    /// of the distribution.
    #[serde(default)]
    pub measures: BTreeMap<String, Vec<f64>>,
    pub step_ms: u64,
    /// How long after its records a part is kept. `0` has no limit.
    #[serde(default)]
    pub retain_seconds: u64,
    pub max_bytes: u64,
    /// A segment with more kinds of records than this gets no part.
    pub max_rows: usize,
}

impl View {
    pub const DEFAULT_MAX_BYTES: u64 = 64 << 20;
    pub const DEFAULT_MAX_ROWS: usize = 20_000;

    /// What is wrong with it, if anything.
    pub fn validate(&self) -> Result<(), String> {
        let known = |attr: &str| {
            matches!(attr, "service" | "level" | "event_name" | "msg")
                || attr
                    .strip_prefix("attributes.")
                    .is_some_and(|name| !name.is_empty())
        };
        if self.name.is_empty() || self.name.len() > 64 {
            return Err("name must have 1 to 64 bytes".into());
        }
        if self.fields.is_empty() && self.measures.is_empty() {
            return Err("a view needs fields or measures".into());
        }
        if self.fields.len() + self.measures.len() > 32 {
            return Err("a view has at most 32 fields and measures".into());
        }
        for (i, field) in self.fields.iter().enumerate() {
            if !known(field) {
                return Err(format!(
                    "`{field}` cannot be a field: use service, level, event_name, msg or attributes.<name>"
                ));
            }
            if self.fields[..i].contains(field) || self.measures.contains_key(field) {
                return Err(format!("`{field}` is there twice"));
            }
        }
        for (attr, limits) in &self.measures {
            if attr.strip_prefix("attributes.").is_none_or(str::is_empty) {
                return Err(format!(
                    "`{attr}` cannot be a measure: use attributes.<name>"
                ));
            }
            if limits.len() > MAX_BOUNDS
                || limits.iter().any(|b| !b.is_finite())
                || limits.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(format!(
                    "the bounds of `{attr}` must be at most {MAX_BOUNDS} increasing numbers"
                ));
            }
        }
        if !(1000..=86_400_000).contains(&self.step_ms) || 86_400_000 % self.step_ms != 0 {
            return Err("step must be between 1s and 1d and divide a day".into());
        }
        if self.retain_seconds != 0 && self.retain_seconds < 60 {
            return Err("max_age must be 0 or at least 60s".into());
        }
        if self.max_bytes < 1 << 20 {
            return Err("max_bytes must be at least 1 MiB".into());
        }
        if !(1..=100_000).contains(&self.max_rows) {
            return Err("max_rows must be between 1 and 100000".into());
        }
        Ok(())
    }

    /// Its name in lower case, with `_` for all but ASCII letters and digits, as
    /// languages for queries want it.
    #[must_use]
    pub fn plain_name(&self) -> String {
        plain(&self.name)
    }

    /// Ten bounds for each power of ten from 0.001 to a billion, for a measure of
    /// which nobody knows the values. Neighbours differ by at most 28%.
    #[must_use]
    pub fn auto_bounds() -> Vec<f64> {
        const STEPS: [u32; 10] = [100, 125, 160, 200, 250, 315, 400, 500, 630, 800];
        let mut bounds: Vec<f64> = (-3..9)
            .flat_map(|power| STEPS.map(|step| (step, power)))
            // From the text, so that 0.2 is the number that everybody means by it.
            .filter_map(|(step, power)| format!("{step}e{}", power - 2).parse().ok())
            .collect();
        bounds.push(1e9);
        bounds
    }

    /// The same for definitions whose parts are the same.
    #[must_use]
    pub fn key(&self) -> String {
        let fields: BTreeSet<_> = self.fields.iter().collect();
        let what = serde_json::json!([VERSION, fields, self.measures, self.step_ms]);
        let mut key = crate::hex(&Sha256::digest(what.to_string()));
        key.truncate(16);
        key
    }

    /// Its fields in the order of the cells of a row, before its measures.
    #[must_use]
    pub fn sorted(&self) -> Vec<&str> {
        let fields: BTreeSet<_> = self.fields.iter().map(String::as_str).collect();
        fields.into_iter().collect()
    }

    /// A plan that asks for all that a row has, as it is stored.
    fn projection(&self) -> PhysicalPlan {
        let attrs = self
            .sorted()
            .into_iter()
            .chain(self.measures.keys().map(String::as_str));
        let fields: BTreeMap<_, _> = attrs
            .enumerate()
            .map(|(i, attr)| {
                let binding = Binding {
                    attr: attr.to_owned(),
                    ty: Type::String,
                    missing: Policy::Unknown,
                    invalid: Policy::Unknown,
                    default: None,
                };
                (format!("f{i:03}"), binding)
            })
            .collect();
        let slots = fields.keys().cloned().zip(0..).collect();
        let count = Reducer {
            op: Op::Count,
            expr: None,
            bounds: vec![],
        };
        PhysicalPlan {
            logical: CheckedLogicalPlan {
                plan: PlanV1 {
                    burn_rate: None,
                    version: 1,
                    profile: "cel-v1".into(),
                    fields,
                    select: None,
                    track: None,
                    populations: BTreeMap::new(),
                    group_by: vec![],
                    reduce: [("n".to_owned(), count)].into(),
                    windows: BTreeMap::new(),
                    evaluation_ms: None,
                    post: BTreeMap::new(),
                    max_groups: 1,
                    memory_bytes: 1 << 20,
                },
                slots,
                outputs: BTreeMap::new(),
                ranges: [("all".to_owned(), (0, u64::MAX))].into(),
                state_bytes: 0,
                lints: vec![],
            },
            predicate: None,
            track: None,
            populations: vec![],
            keys: vec![],
            reductions: vec![None],
            post: vec![],
        }
    }
}

/// See [`View::plain_name`].
#[must_use]
pub fn plain(name: &str) -> String {
    let letters = name.chars().map(|c| match c {
        'A'..='Z' => c.to_ascii_lowercase(),
        'a'..='z' | '0'..='9' => c,
        _ => '_',
    });
    letters.collect()
}

/// `view.json`
#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    version: u32,
    view: View,
    /// Whether new segments still get parts.
    active: bool,
    /// The newest time of records that are gone and in no part.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    uncovered_max_ms: Option<u64>,
    /// There was a segment that can have records with a `vela.key`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    keyed: bool,
}
impl State {
    fn read(dir: &Path) -> Option<Self> {
        let bytes = fs_security::read_regular_file_bounded(&dir.join(STATE), 256 << 10).ok()?;
        let state: Self = serde_json::from_slice(&bytes).ok()?;
        (state.version == VERSION && state.view.validate().is_ok()).then_some(state)
    }
    fn write(&self, dir: &Path, access: EvidenceAccess) -> Result<(), FsError> {
        crate::atomic_write_json_with_access(&dir.join(STATE), self, access)
    }
}

/// The name of a part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Name {
    first: u64,
    last: u64,
    min_ms: u64,
    max_ms: u64,
    /// Which records of a segment are left out. See [`Current::replaced`].
    replaced: u64,
}
impl Name {
    fn parse(name: &str) -> Option<Self> {
        let mut numbers = name.strip_suffix(PART)?.split('-').map(|digits| {
            let valid = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
            valid.then(|| digits.parse().ok()).flatten()
        });
        let mut next = || numbers.next().flatten();
        let name = Self {
            first: next()?,
            last: next()?,
            min_ms: next()?,
            max_ms: next()?,
            replaced: next()?,
        };
        (numbers.next().is_none() && name.first <= name.last && name.min_ms <= name.max_ms)
            .then_some(name)
    }
    fn numbers(self) -> [u64; 5] {
        [
            self.first,
            self.last,
            self.min_ms,
            self.max_ms,
            self.replaced,
        ]
    }
    fn file(self) -> String {
        let Self {
            first,
            last,
            min_ms,
            max_ms,
            replaced,
        } = self;
        format!("{first:020}-{last:020}-{min_ms}-{max_ms}-{replaced}{PART}")
    }
    fn within(self, other: Self) -> bool {
        self != other && other.first <= self.first && self.last <= other.last
    }
}

fn size(dir: &Path, part: Name) -> u64 {
    let path = dir.join(part.file());
    path.symlink_metadata().map_or(0, |m| m.len())
}

/// The files of one view.
#[derive(Default)]
struct Files {
    parts: Vec<Name>,
    none: BTreeSet<u64>,
    /// Parts that a larger one replaces, or another one of the same generation.
    merged: Vec<Name>,
}
impl Files {
    fn list(dir: &Path) -> io::Result<Self> {
        let mut all = Vec::new();
        let mut files = Self::default();
        for entry in dir.read_dir()? {
            let name = entry?.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(part) = Name::parse(name) {
                all.push(part);
            } else if let Some(n) = name.strip_suffix(NONE).and_then(|n| n.parse().ok()) {
                files.none.insert(n);
            }
        }
        // The largest of those that start with the same generation comes first.
        all.sort_unstable_by_key(|part| (part.first, std::cmp::Reverse(part.last)));
        for part in all {
            match files.parts.last() {
                Some(&last) if part.within(last) => files.merged.push(part),
                _ => files.parts.push(part),
            }
        }
        Ok(files)
    }
    /// The parts of one generation alone: one, unless its owner was interrupted when
    /// it made another.
    fn of(&self, n: u64) -> impl Iterator<Item = Name> {
        let all = self.parts.iter().chain(&self.merged).copied();
        all.filter(move |part| part.first == n && part.last == n)
    }
    fn covers(&self, n: u64) -> bool {
        self.parts.iter().any(|p| (p.first..=p.last).contains(&n))
    }
}

/// The views of a stream that can be read.
fn views(stream: &Path) -> Vec<(PathBuf, State)> {
    let Ok(entries) = stream.join(DIR).read_dir() else {
        return vec![];
    };
    let mut views: Vec<_> = entries
        .flatten()
        .filter_map(|entry| Some((entry.path(), State::read(&entry.path())?)))
        .collect();
    views.sort_by(|a, b| a.0.cmp(&b.0));
    views
}

/// The directories of views that no reader understands, as their definition is
/// damaged or they are of another version.
fn unreadable(stream: &Path) -> Vec<PathBuf> {
    let entries = stream.join(DIR).read_dir().into_iter().flatten().flatten();
    let mut dirs: Vec<_> = entries
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .map(|entry| entry.path())
        .filter(|dir| State::read(dir).is_none())
        .collect();
    dirs.sort();
    dirs
}

/// Those of an older version.
fn outdated(stream: &Path) -> Vec<PathBuf> {
    #[derive(Deserialize)]
    struct Versioned {
        version: u32,
    }
    let mut dirs = unreadable(stream);
    dirs.retain(|dir| {
        fs_security::read_regular_file_bounded(&dir.join(STATE), 256 << 10)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .is_some_and(|state: Versioned| state.version < VERSION)
    });
    dirs
}

/// Remove the files of a view, and nothing else. The definition goes last, so that
/// what is left after a crash is still known as one. Returns their size.
fn remove_view(dir: &Path) -> Result<u64, FsError> {
    let mut removed = 0;
    for entry in dir.read_dir()? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().unwrap_or_default();
        if name.ends_with(PART) || name.ends_with(NONE) {
            removed += entry.metadata()?.len();
            std::fs::remove_file(entry.path())?;
        }
    }
    let state = dir.join(STATE);
    removed += state.symlink_metadata()?.len();
    std::fs::remove_file(state)?;
    let _ = std::fs::remove_dir(dir);
    Ok(removed)
}

/// Make `wanted` the views of a stream, as its owner. Others keep what they
/// have, and get nothing new.
pub fn declare(stream: &Path, wanted: &[View], access: EvidenceAccess) -> Result<(), FsError> {
    let root = stream.join(DIR);
    let mut keys = BTreeSet::new();
    if !wanted.is_empty() {
        fs_security::ensure_dir_with_access(&root, access)?;
    }
    for view in wanted {
        view.validate().map_err(FsError::InvalidJob)?;
        let key = view.key();
        let dir = root.join(&key);
        let known = State::read(&dir);
        let state = State {
            version: VERSION,
            view: view.clone(),
            active: true,
            uncovered_max_ms: match &known {
                Some(known) => known.uncovered_max_ms,
                // A new view has nothing of what is already gone.
                None => crate::pruned_watermark_checked(stream)?,
            },
            keyed: known.as_ref().is_some_and(|known| known.keyed),
        };
        let same = known.is_some_and(|known| known.active && known.view == *view);
        if !same {
            fs_security::ensure_dir_with_access(&dir, access)?;
            state.write(&dir, access)?;
        }
        keys.insert(key);
    }
    for (dir, mut state) in views(stream) {
        if state.active && !keys.contains(&state.view.key()) {
            state.active = false;
            state.write(&dir, access)?;
        }
    }
    Ok(())
}

/// The highest generation that a part has. A stream that lost all its files
/// must not use it again, as its records would hide behind the part.
pub(crate) fn last_generation(stream: &Path) -> Option<u64> {
    let entries = stream.join(DIR).read_dir().ok()?;
    let files = entries
        .flatten()
        .filter_map(|entry| Files::list(&entry.path()).ok());
    files
        .filter_map(|files| {
            let parts = files.parts.into_iter().chain(files.merged);
            let none = files.none.into_iter();
            parts.map(|part| part.last).chain(none).max()
        })
        .max()
}

/// Which records of a segment later ones replace. See [`Current::replaced`].
pub(super) fn replaced(meta: &SegmentMeta, current: &Current) -> Option<u64> {
    if keys::segment_may_have_key(meta) {
        current.replaced()
    } else {
        Some(0)
    }
}

/// The files of a stream, and which of their records are current.
fn current_files(stream: &Path) -> Result<Vec<StoreFile>, FsError> {
    let listing = layout::list_for_query(stream, None)?;
    let mut unlisted = listing.unreadable;
    let mut files = crate::scan::files(listing);
    let has_key = |file: &StoreFile| file.meta.as_ref().is_some_and(keys::segment_may_have_key);
    // Without a key in a segment there is nothing to replace in it.
    if !files.iter().any(has_key) {
        return Ok(files);
    }
    let mut older = Vec::new();
    if unlisted > 0 {
        // A file that cannot be listed only replaces records of those before it.
        let listed: BTreeSet<_> = files.iter().filter_map(|f| generation(&f.path)).collect();
        let names = layout::store_names(stream)?.into_iter().map(|(n, _)| n);
        if let Some(lost) = names.filter(|n| !listed.contains(n)).max() {
            let is_older = |file: &StoreFile| generation(&file.path).is_none_or(|n| n < lost);
            (older, files) = files.into_iter().partition(is_older);
            for file in &mut older {
                file.current = Current::unknown();
            }
            unlisted = 0;
        }
    }
    keys::resolve_for_files(stream, &mut files, unlisted, None, &super::fast());
    older.append(&mut files);
    Ok(older)
}

/// To be called before the records of generation `n` are removed for good.
/// They are at most as new as the retention watermark says.
pub(crate) fn before_removal(stream: &Path, n: u64) -> Result<(), FsError> {
    if !stream.join(DIR).exists() {
        return Ok(());
    }
    let removed = crate::pruned_watermark_checked(stream)?;
    let access = fs_security::detect_existing_dir_evidence_access(stream)?;
    let mut files = None;
    for (dir, mut state) in views(stream) {
        let mut covered = Files::list(&dir)?.covers(n);
        if covered && state.keyed {
            if files.is_none() {
                files = Some(current_files(stream)?);
            }
            covered = finish(
                stream,
                &dir,
                &state.view,
                n,
                files.as_deref().unwrap_or(&[]),
                access,
            )?;
        }
        if state.uncovered_max_ms < removed && !covered {
            state.uncovered_max_ms = removed;
            state.write(&dir, access)?;
        }
    }
    Ok(())
}

/// Make the part of a generation what it has to stay. Returns whether there is one.
fn finish(
    stream: &Path,
    dir: &Path,
    view: &View,
    n: u64,
    files: &[StoreFile],
    access: EvidenceAccess,
) -> Result<bool, FsError> {
    let old: Vec<_> = Files::list(dir)?.of(n).collect();
    if old.is_empty() {
        // One of several, which was finished with them.
        return Ok(true);
    }
    let is_there = |file: &&StoreFile| file.meta.is_some() && generation(&file.path) == Some(n);
    if let Some(StoreFile {
        path,
        meta: Some(meta),
        current,
        ..
    }) = files.iter().find(is_there)
    {
        let now = replaced(meta, current);
        if let Some(fits) = old.iter().find(|old| now == Some(old.replaced)) {
            replace(dir, *fits, &old)?;
            return Ok(true);
        }
        if let Some(Built::Part(name, table)) = now.map(|_| build(view, path, meta, current)) {
            part::write(dir, name, &table, access)?;
            replace(dir, name, &old)?;
            return Ok(true);
        }
    } else if !payload_is_there(stream, n)? {
        // Its records went before, and this is only the rest of the removal.
        return Ok(true);
    }
    // It could count records that others replaced.
    skip(dir, n, access)?;
    for old in old {
        std::fs::remove_file(dir.join(old.file()))?;
    }
    Ok(false)
}

/// Remove other versions of a part. Their segment is there for who wants to read them.
fn replace(dir: &Path, part: Name, old: &[Name]) -> Result<u64, FsError> {
    let mut removed = 0;
    for old in old.iter().filter(|old| **old != part) {
        removed += size(dir, *old);
        std::fs::remove_file(dir.join(old.file()))?;
    }
    Ok(removed)
}

/// Whether the records of a generation are still there, readable or not.
fn payload_is_there(stream: &Path, n: u64) -> Result<bool, FsError> {
    use layout::StoreName::{Active, Segment};
    for entry in stream.read_dir()? {
        let name = entry?.file_name();
        let known = name.to_str().and_then(layout::parse_store_name);
        if matches!(known, Some(Segment(at) | Active(at)) if at == n) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn touch(path: &Path) {
    let file = std::fs::File::options().append(true).open(path);
    let _ = file.and_then(|file| file.set_modified(std::time::SystemTime::now()));
}
fn age_ms(path: &Path) -> Option<u128> {
    let modified = path.symlink_metadata().and_then(|m| m.modified()).ok()?;
    Some(modified.elapsed().ok()?.as_millis())
}

/// What the owner does for the views of a stream now and then: make missing
/// parts, newest first, merge small ones and remove old ones. Returns the bytes
/// that it added and removed.
pub(crate) fn maintain(
    stream: &Path,
    access: EvidenceAccess,
    now_ms: u64,
    stop: &dyn Fn() -> bool,
) -> Result<(u64, u64), FsError> {
    let (mut added, mut removed) = (0, 0);
    for (dir, state) in views(stream) {
        let mut state = state;
        if state.active {
            let (more, less) = fill(stream, &dir, &mut state, access, stop)?;
            added += more;
            removed += less;
        }
        let (more, less) = tidy(stream, &dir, state, access, now_ms)?;
        added += more;
        removed += less;
    }
    // By now there are new parts for what is there.
    if !stop() {
        for dir in outdated(stream) {
            removed += remove_view(&dir)?;
        }
    }
    Ok((added, removed))
}

/// The same for a stream that has no writer, which is to be called before its old
/// records are removed. `None` if `stop` came first or it has a writer after all,
/// so that nothing should be removed yet.
pub fn maintain_unopened(
    stream: &Path,
    wanted: &[View],
    retain_seconds: u64,
    access: EvidenceAccess,
    now_ms: u64,
    stop: &dyn Fn() -> bool,
) -> Result<Option<(u64, u64)>, FsError> {
    if wanted.is_empty() && !stream.join(DIR).exists() {
        return Ok(Some((0, 0)));
    }
    let _lock = match store::try_lock_stream_dir(stream) {
        Ok(lock) => lock,
        Err(FsError::StreamBusy | FsError::UnsupportedFormat(_)) => return Ok(None),
        Err(err) => return Err(err),
    };
    declare(stream, wanted, access)?;
    if !wanted.is_empty() && retain_seconds > 0 {
        // Only a sealed segment gets a part.
        let cutoff = now_ms.saturating_sub(retain_seconds.saturating_mul(1000));
        for path in layout::list(stream)?.actives {
            let old = store::summarize_active_file_checked(&path)
                .is_ok_and(|(_, known)| known.record_count > 0 && known.max_ts_ms < cutoff);
            if let Some(n) = generation(&path)
                && old
            {
                let level = crate::Policy::default().zstd_level;
                store::compress_with_access(stream, n, level, access)?;
            }
        }
    }
    let done = maintain(stream, access, now_ms, stop)?;
    Ok((!stop()).then_some(done))
}

fn fill(
    stream: &Path,
    dir: &Path,
    state: &mut State,
    access: EvidenceAccess,
    stop: &dyn Fn() -> bool,
) -> Result<(u64, u64), FsError> {
    let files = Files::list(dir)?;
    let compare =
        state.keyed && age_ms(&dir.join(STATE)).is_some_and(|age| age >= u128::from(COMPARE_MS));
    let lacks = |n: u64| {
        !files.none.contains(&n) && (!files.covers(n) || compare && files.of(n).next().is_some())
    };
    let sealed = |name: &std::ffi::OsStr| match name.to_str().and_then(layout::parse_store_name) {
        Some(layout::StoreName::Index(n)) => Some(n),
        _ => None,
    };
    let mut any = false;
    for entry in stream.read_dir()? {
        any |= sealed(&entry?.file_name()).is_some_and(lacks);
    }
    if !any {
        return Ok((0, 0));
    }
    let mut segments: Vec<_> = current_files(stream)?
        .into_iter()
        .filter_map(|file| {
            let (n, meta) = (generation(&file.path)?, file.meta?);
            // If it is not known which records are current, this is tried again later.
            let replaced = replaced(&meta, &file.current)?;
            let old: Vec<_> = files.of(n).collect();
            let fits = matches!(old[..], [old] if old.replaced == replaced);
            (lacks(n) && !fits && meta.raw_prefix_sha256.is_some()).then_some((
                n,
                old,
                file.path,
                meta,
                file.current,
            ))
        })
        .collect();
    segments.sort_unstable_by_key(|(n, ..)| std::cmp::Reverse(*n));
    let (mut added, mut removed) = (0, 0);
    for (n, old, path, meta, current) in segments {
        if stop() {
            return Ok((added, removed));
        }
        if !state.keyed && keys::segment_may_have_key(&meta) {
            state.keyed = true;
            state.write(dir, access)?;
        }
        match build(&state.view, &path, &meta, &current) {
            Built::Part(name, table) => {
                added += part::write(dir, name, &table, access)?;
                removed += replace(dir, name, &old)?;
            }
            Built::Nothing if old.is_empty() => skip(dir, n, access)?,
            Built::Nothing => {}
        }
    }
    if compare {
        touch(&dir.join(STATE));
    }
    Ok((added, removed))
}

/// Make no part of this generation again.
fn skip(dir: &Path, n: u64, access: EvidenceAccess) -> Result<(), FsError> {
    let path = dir.join(format!("{n:020}{NONE}"));
    Ok(fs_security::atomic_write_evidence(&path, b"", access)?)
}

pub(super) fn generation(path: &Path) -> Option<u64> {
    match layout::parse_store_name(path.file_name()?.to_str()?)? {
        layout::StoreName::Active(n)
        | layout::StoreName::Segment(n)
        | layout::StoreName::Index(n) => Some(n),
    }
}

/// What became of a segment.
enum Built {
    Part(Name, Table),
    /// It is damaged, or has too many kinds of records.
    Nothing,
}
fn build(view: &View, path: &Path, meta: &SegmentMeta, current: &Current) -> Built {
    let (Some(n), Some(replaced)) = (generation(path), replaced(meta, current)) else {
        return Built::Nothing;
    };
    let plan = view.projection();
    let pace = super::fast();
    let spec = QuerySpec::default();
    let what = Scope {
        spec: &spec,
        filters: false,
        counted: false,
    };
    let keep = vec![true; meta.blocks.as_ref().map_or(0, |b| b.parts.len())];
    let source = Source::new(path, meta, current, &keep);
    let mut rows = Rows::default();
    let (mut min_ms, mut max_ms) = (u64::MAX, 0);
    let intact = project_file(
        &source,
        &plan,
        &pace,
        what,
        &mut Forward(|t, row: &mut RowSlots| {
            if rows.len() <= view.max_rows {
                rows.add(view, t, &row.0);
                min_ms = min_ms.min(t);
                max_ms = max_ms.max(t);
            }
        }),
    );
    if rows.len() == 0 && replaced != 0 {
        // Others have replaced all of its records, and a part has to say so.
        (min_ms, max_ms) = (meta.min_ts_ms, meta.max_ts_ms);
    }
    if !intact || min_ms > max_ms || rows.len() > view.max_rows {
        return Built::Nothing;
    }
    let name = Name {
        first: n,
        last: n,
        min_ms,
        max_ms,
        replaced,
    };
    let mut table = rows.table(view);
    table.raw_sha256.clone_from(&meta.raw_prefix_sha256);
    Built::Part(name, table)
}

fn tidy(
    stream: &Path,
    dir: &Path,
    mut state: State,
    access: EvidenceAccess,
    now_ms: u64,
) -> Result<(u64, u64), FsError> {
    let files = Files::list(dir)?;
    let view = &state.view;
    let size = |name: &Name| size(dir, *name);
    let remove = |name: &Name| -> Result<u64, FsError> {
        let len = size(name);
        std::fs::remove_file(dir.join(name.file()))?;
        Ok(len)
    };
    let (mut added, mut removed) = (0, 0);

    let mut present = BTreeSet::new();
    for entry in stream.read_dir()? {
        present.extend(generation(Path::new(&entry?.file_name())));
    }
    for n in &files.none {
        // It says nothing once the segment is gone.
        if !present.contains(n) && last_generation(stream) != Some(*n) {
            let _ = std::fs::remove_file(dir.join(format!("{n:020}{NONE}")));
        }
    }

    // The newest part stays, as its number keeps the stream from using it again.
    let newest = files.parts.iter().map(|part| part.last).max();
    let mut old: Vec<_> = files
        .parts
        .iter()
        .filter(|p| Some(p.last) != newest)
        .collect();
    old.sort_unstable_by_key(|part| part.max_ms);
    let cutoff = match view.retain_seconds {
        0 => 0,
        seconds => now_ms.saturating_sub(seconds.saturating_mul(1000)),
    };
    let mut total: u64 = files.parts.iter().map(size).sum();
    let mut gone = Vec::new();
    for part in old {
        if part.max_ms >= cutoff && total <= view.max_bytes {
            break;
        }
        total = total.saturating_sub(size(part));
        gone.push(*part);
    }
    let there = |part: &Name| present.range(part.first..=part.last).count() > 0;
    // The records of others are still there, until `before_removal`.
    let lost = gone.iter().filter(|part| !there(part));
    if let Some(max) = lost.map(|part| part.max_ms).max()
        && state.uncovered_max_ms < Some(max)
    {
        state.uncovered_max_ms = Some(max);
        state.write(dir, access)?;
    }
    for part in &gone {
        if there(part) {
            skip(dir, part.first, access)?;
        }
        removed += remove(part)?;
    }

    for part in &files.merged {
        let age = age_ms(&dir.join(part.file()));
        // One that is too old must not come back with another version.
        let is_old = files
            .parts
            .iter()
            .any(|now| gone.contains(now) && part.within(*now));
        if is_old || age.is_some_and(|age| age >= u128::from(GRACE_MS)) {
            removed += remove(part)?;
        }
    }

    // Parts of which no segment is left, next to each other.
    let mut group: Vec<Name> = Vec::new();
    let mut bytes = 0;
    for part in &files.parts {
        let len = size(part);
        // A generation in between that is still there must stay on its own.
        let joins = group
            .first()
            .is_none_or(|first| present.range(first.first..=part.last).count() == 0);
        if there(part) || gone.contains(part) || !joins || bytes + len > MERGED_BYTES {
            group.clear();
            bytes = 0;
        }
        if there(part) || gone.contains(part) || len > MERGED_BYTES / 2 {
            continue;
        }
        group.push(*part);
        bytes += len;
        if group.len() == MERGE {
            added += merge(dir, &state.view, &group, access)?;
            group.clear();
            bytes = 0;
        }
    }
    Ok((added, removed))
}

/// Make one part of several. A damaged one keeps all of them as they are.
fn merge(dir: &Path, view: &View, group: &[Name], access: EvidenceAccess) -> Result<u64, FsError> {
    let mut rows = Rows::default();
    let mut name = Name {
        replaced: 0,
        ..group[0]
    };
    for part in group {
        let Some(more) = part::read(dir, *part, view, &Wanted::all(view), None) else {
            return Ok(0);
        };
        rows.merge(&more);
        name.last = name.last.max(part.last);
        name.min_ms = name.min_ms.min(part.min_ms);
        name.max_ms = name.max_ms.max(part.max_ms);
    }
    let added = part::write(dir, name, &rows.table(view), access)?;
    // The old ones wait for their time from now.
    for part in group {
        touch(&dir.join(part.file()));
    }
    Ok(added)
}

/// How a view answers a plan.
struct Match {
    /// For each slot of the plan, the cell of a row.
    cells: Vec<usize>,
    service: Option<usize>,
    level: Option<usize>,
}

/// `None` if the plan needs something that the view does not have.
fn covers(view: &View, p: &PhysicalPlan, engine: &Engine<'_>, spec: &QuerySpec) -> Option<Match> {
    let plain = spec.contains.is_none()
        && spec.code.is_none()
        && spec.field_equals.is_empty()
        && spec.filter.is_none();
    if !engine.ignores_time() || !plain {
        return None;
    }
    let fields = view.sorted();
    let field = |attr: &str| fields.iter().position(|field| *field == attr);
    let mut cells = Vec::new();
    for (slot, binding) in p.logical.plan.fields.values().enumerate() {
        cells.push(if let Some(cell) = field(&binding.attr) {
            cell
        } else {
            let cell = view
                .measures
                .keys()
                .position(|attr| *attr == binding.attr)?;
            if !p.summarizes(slot, &view.measures[&binding.attr]) {
                return None;
            }
            fields.len() + cell
        });
    }
    let (service, level) = (field("service"), field("level"));
    if spec.service.is_some() && service.is_none() || spec.min_level.is_some() && level.is_none() {
        return None;
    }
    Some(Match {
        cells,
        service,
        level,
    })
}

/// Where the steps of a part are, seen from a query.
enum Place {
    Outside,
    Inside,
    /// Some records of the step can be outside and some inside.
    Across,
}
fn place(p: &PhysicalPlan, spec: &QuerySpec, step: u64, step_ms: u64) -> Place {
    let last = step + step_ms - 1;
    let within = |lo: u64, hi: u64| match (lo <= step && last <= hi, step <= hi && lo <= last) {
        (true, _) => Some(true),
        (_, false) => Some(false),
        _ => None,
    };
    let (from_ms, to_ms) = bounds(spec);
    match within(from_ms, to_ms) {
        None => return Place::Across,
        Some(false) => return Place::Outside,
        Some(true) => {}
    }
    let mut any = false;
    for &(lo, hi) in p.logical.ranges.values() {
        match within(lo, hi) {
            None => return Place::Across,
            Some(inside) => any |= inside,
        }
    }
    if any { Place::Inside } else { Place::Outside }
}

/// The view that answers for a stream.
pub(super) struct Chosen {
    dir: PathBuf,
    view: View,
    how: Match,
    files: Files,
}

/// The generations of a stream when a query began.
pub(super) struct Listed<'a> {
    /// Those that can be read instead of a part, and what [`replaced`] says of them.
    pub(super) segments: BTreeMap<u64, (&'a SegmentMeta, Option<u64>)>,
    /// Those that have any file.
    pub(super) present: BTreeSet<u64>,
    /// Only use parts for what is not there.
    pub(super) history_only: bool,
}

/// What a part has the records of.
#[derive(Clone, Copy)]
enum Origin<'a> {
    Gone,
    /// A segment that is still there.
    Segment(&'a SegmentMeta),
}

impl<'a> Listed<'a> {
    /// `None` if the part must not be used, as its records are read, or are not known
    /// to be gone, or others have replaced some since.
    fn origin(&self, part: Name) -> Option<Origin<'a>> {
        if self.present.range(part.first..=part.last).next().is_none() {
            return Some(Origin::Gone);
        }
        if self.history_only || part.first != part.last {
            return None;
        }
        let (meta, replaced) = self.segments.get(&part.first)?;
        (*replaced == Some(part.replaced)).then_some(Origin::Segment(meta))
    }
}

/// A part, unless it is damaged or not of the segment that is there.
fn read_part(
    dir: &Path,
    name: Name,
    view: &View,
    wanted: &Wanted,
    origin: Origin<'_>,
    pace: &Pacer,
) -> Option<Table> {
    part::read(dir, name, view, wanted, Some(pace)).filter(|table| match origin {
        Origin::Gone => true,
        Origin::Segment(meta) => {
            table.raw_sha256.is_some() && table.raw_sha256 == meta.raw_prefix_sha256
        }
    })
}

/// What a view did for a query.
#[derive(Default)]
pub(super) struct Used {
    /// Generations that are accounted for.
    pub(super) generations: BTreeSet<u64>,
    pub(super) damaged: usize,
    pub(super) reasons: Vec<String>,
}

impl Chosen {
    /// To be called after the generations were listed: of those that are not
    /// there, a part has the records.
    pub(super) fn find(
        stream: &Path,
        p: &PhysicalPlan,
        engine: &Engine<'_>,
        spec: &QuerySpec,
    ) -> Option<Self> {
        let (from_ms, to_ms) = bounds(spec);
        let mut edges = vec![from_ms, to_ms.saturating_add(1)];
        for (lo, hi) in p.logical.ranges.values() {
            edges.extend([*lo, hi.saturating_add(1)]);
        }
        views(stream)
            .into_iter()
            .filter_map(|(dir, state)| {
                let how = covers(&state.view, p, engine, spec)?;
                let files = Files::list(&dir).ok()?;
                let wanted = |part: &&Name| {
                    part.max_ms >= from_ms
                        && part.min_ms <= to_ms
                        && p.intersects(part.min_ms, part.max_ms)
                };
                let step = state.view.step_ms;
                let cut = files.parts.iter().filter(wanted).any(|part| {
                    let within = |edge: &u64| (part.min_ms..=part.max_ms).contains(edge);
                    edges.iter().any(|edge| within(edge) && edge % step != 0)
                });
                let files_of = files.parts.iter().filter(wanted);
                let bytes: u64 = files_of.map(|part| size(&dir, *part)).sum();
                // The one that lacks least, loses least at the ends of the
                // range, and is the least to read.
                let lacks = state.uncovered_max_ms.filter(|ms| *ms >= from_ms);
                let view = state.view;
                let chosen = Self {
                    dir,
                    view,
                    how,
                    files,
                };
                Some(((lacks, if cut { step } else { 0 }, bytes), chosen))
            })
            .min_by_key(|(rank, _)| *rank)
            .map(|(_, chosen)| chosen)
    }

    pub(super) fn dir(self) -> PathBuf {
        self.dir
    }

    /// Give the engine the records of all parts that fit.
    pub(super) fn push(
        &self,
        p: &PhysicalPlan,
        spec: &QuerySpec,
        pace: &Pacer,
        engine: &mut Engine<'_>,
        stream: &Listed<'_>,
    ) -> Used {
        let mut used = Used::default();
        let (from_ms, to_ms) = bounds(spec);
        let mut across = BTreeSet::new();
        let wanted = Wanted::all(&self.view);
        for part in &self.files.parts {
            if pace.expired() {
                break;
            }
            let Some(origin) = stream.origin(*part) else {
                continue;
            };
            let gone = matches!(origin, Origin::Gone);
            if part.max_ms < from_ms
                || part.min_ms > to_ms
                || !p.intersects(part.min_ms, part.max_ms)
            {
                continue;
            }
            let read = read_part(&self.dir, *part, &self.view, &wanted, origin, pace);
            let Some(table) = read else {
                used.damaged += usize::from(gone && !pace.expired());
                continue;
            };
            let mut places: Vec<(u64, Place)> = Vec::new();
            for &step in &table.steps {
                if places.last().is_none_or(|(last, _)| *last != step) {
                    places.push((step, place(p, spec, step, self.view.step_ms)));
                }
            }
            let mut crossing = places
                .iter()
                .filter(|(_, place)| matches!(place, Place::Across))
                .map(|(step, _)| *step)
                .peekable();
            // The records can still be read one by one.
            if crossing.peek().is_some() && !gone {
                continue;
            }
            across.extend(crossing);
            if self.rows(p, spec, pace, engine, &table, &places).is_none() {
                used.damaged += usize::from(gone);
                continue;
            }
            if !gone {
                used.generations.insert(part.first);
            }
        }
        if !across.is_empty() {
            let step = self.view.step_ms;
            let left_out: Vec<_> = across
                .iter()
                .take(4)
                .map(|from| format!("{from} to {}", from + step - 1))
                .collect();
            used.reasons.push(format!(
                "older data is kept in steps of {step} ms, and those only partly in the range were left out: {}{}",
                left_out.join(", "),
                if across.len() > 4 { ", ..." } else { "" }
            ));
        }
        used
    }

    /// `None`, and nothing given, if it cannot be told which rows match.
    fn rows(
        &self,
        p: &PhysicalPlan,
        spec: &QuerySpec,
        pace: &Pacer,
        engine: &mut Engine<'_>,
        table: &Table,
        places: &[(u64, Place)],
    ) -> Option<()> {
        let fields = self.view.fields.len();
        // Whether the records of a row match depends on two of its cells.
        let of = |row: usize, at: Option<usize>| at.map(|at| table.cells[at][row] as usize);
        let who = |row| (of(row, self.how.service), of(row, self.how.level));
        let text = |value: Option<usize>| match value.map(|i| &table.values[i]) {
            Some(Cell::Text(text)) => Some(text.clone()),
            _ => None,
        };
        let mut matches = BTreeMap::new();
        if spec.service.is_some() || spec.min_level.is_some() {
            let timeless = QuerySpec {
                from_ms: None,
                to_ms: None,
                ..spec.clone()
            };
            for row in 0..table.len() {
                let who = who(row);
                if matches.contains_key(&who) {
                    continue;
                }
                let mut like = vela_core::LogRecord::default().into_row(None);
                if spec.service.is_some() {
                    like.service = text(who.0)?.as_ref().into();
                }
                if spec.min_level.is_some() {
                    like.level = Severity::parse(&text(who.1)?)?;
                }
                matches.insert(who, timeless.matches(&like));
            }
        }
        let all_limits: Vec<&Vec<f64>> = self.view.measures.values().collect();
        let scalars = table.values();
        // The numbers of each measure up to this row, and those in each bucket.
        let mut numbers = vec![0; table.measures.len()];
        let mut dense: Vec<Vec<u64>> = (all_limits.iter())
            .map(|limits| vec![0; limits.len() + 1])
            .collect();
        let mut places = places.iter().peekable();
        let mut slots = p.row();
        for (row, (step, n)) in table.steps.iter().zip(&table.counts).enumerate() {
            if row % 4096 == 4095 && !pace.batch(0) {
                break;
            }
            while places.next_if(|(at, _)| at < step).is_some() {}
            // Of a measure, the number of its next row.
            let mut here = vec![None; numbers.len()];
            for ((here, at), measure) in here.iter_mut().zip(&mut numbers).zip(&table.measures) {
                if measure.rows.get(*at) == Some(&(row as u32)) {
                    *here = Some(*at);
                    *at += 1;
                }
            }
            let inside = matches!(places.peek(), Some((_, Place::Inside)));
            if !inside || !matches.get(&who(row)).unwrap_or(&true) {
                continue;
            }
            for ((here, measure), counts) in here.iter().zip(&table.measures).zip(&mut dense) {
                if let Some(at) = here {
                    counts.fill(0);
                    for &(bucket, n) in measure.buckets(*at) {
                        counts[usize::from(bucket)] = n;
                    }
                }
            }
            let mut summaries = Vec::with_capacity(self.how.cells.len());
            for (slot, &cell) in slots.0.iter_mut().zip(&self.how.cells) {
                let numbers = cell.checked_sub(fields).and_then(|i| Some((i, here[i]?)));
                let Some((i, at)) = numbers else {
                    *slot = scalars[table.cells[cell][row] as usize].clone();
                    summaries.push(None);
                    continue;
                };
                let measure = &table.measures[i];
                let min = &scalars[measure.min[at] as usize];
                *slot = min.clone();
                summaries.push(Some(Summary {
                    sum: match measure.sums[at] {
                        Sum::Ints(sum) => Some(sum),
                        Sum::Doubles(_) => None,
                    },
                    min,
                    max: &scalars[measure.max[at] as usize],
                    counts: &dense[i],
                    bounds: all_limits[i],
                }));
            }
            engine.push_summary(*step, &mut slots, *n, &summaries);
        }
        Some(())
    }
}

/// Up to when records are missing in a stream and in its view, or that nobody knows.
pub(super) fn uncovered(dir: &Path) -> Result<Option<u64>, ()> {
    State::read(dir)
        .map(|state| state.uncovered_max_ms)
        .ok_or(())
}

/// A view as somebody who asks for data sees it.
#[derive(Debug, Clone, Serialize)]
pub struct ViewReport {
    pub view: View,
    pub active: bool,
    /// The times that it can answer for, in milliseconds.
    pub from_ms: Option<u64>,
    pub to_ms: Option<u64>,
    /// Older records than this are missing.
    pub missing_up_to_ms: Option<u64>,
    pub parts: usize,
    pub bytes: u64,
    /// Segments without a part, mostly as they have too many kinds of records.
    pub skipped: usize,
    /// Some segments had records with a `vela.key`.
    pub keyed: bool,
}

/// The views of a stream.
#[must_use]
pub fn report(stream: &Path) -> Vec<ViewReport> {
    let mut reports = Vec::new();
    for (dir, state) in views(stream) {
        let Ok(files) = Files::list(&dir) else {
            continue;
        };
        reports.push(ViewReport {
            view: state.view,
            active: state.active,
            from_ms: files.parts.iter().map(|p| p.min_ms).min(),
            to_ms: files.parts.iter().map(|p| p.max_ms).max(),
            missing_up_to_ms: state.uncovered_max_ms,
            parts: files.parts.len(),
            bytes: files.parts.iter().map(|part| size(&dir, *part)).sum(),
            skipped: files.none.len(),
            keyed: state.keyed,
        });
    }
    reports
}

/// What can still be asked of times whose records are gone.
#[derive(Debug, Clone, Serialize)]
pub struct HistoryReport {
    /// The name of the directory of the stream.
    pub stream: String,
    /// The name of the view, and what tells it from others with this name.
    pub view: String,
    #[serde(skip)]
    pub key: String,
    pub fields: Vec<String>,
    /// Numbers that `sum`, `min`, `max` and `histogram` can use, with the bounds
    /// that a histogram can have. Nothing else can be done with them.
    pub measures: BTreeMap<String, Vec<f64>>,
    pub step_ms: u64,
    /// A range that starts at `from_ms` and ends at `to_ms`, or that many whole
    /// steps later or earlier, can be asked for.
    pub from_ms: u64,
    pub to_ms: u64,
    /// Up to then, records are missing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_up_to_ms: Option<u64>,
    /// Some records had a `vela.key`. One that was replaced after its segment was
    /// removed counts as well as the one that replaced it.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub keyed: bool,
}

/// What the views of all streams below `root` can answer, and those directories of
/// views that cannot be read, below `root`.
pub fn histories(
    root: &Path,
    signal: crate::SignalFilter,
    pace: &Pacer,
) -> Result<(Vec<HistoryReport>, Vec<PathBuf>), FsError> {
    let (mut all, mut lost) = (Vec::new(), Vec::new());
    crate::visit_data_streams(root, signal, Some(pace), |stream| {
        let name = stream
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let below = |dir: PathBuf| dir.strip_prefix(root).map(Path::to_path_buf).unwrap_or(dir);
        lost.extend(unreadable(stream).into_iter().map(below));
        for known in report(stream) {
            if let (Some(from_ms), Some(to_ms)) = (known.from_ms, known.to_ms) {
                let step = known.view.step_ms;
                all.push(HistoryReport {
                    stream: name.clone(),
                    view: known.view.name.clone(),
                    key: known.view.key(),
                    fields: known.view.fields,
                    measures: known.view.measures,
                    step_ms: known.view.step_ms,
                    from_ms: from_ms / step * step,
                    to_ms: to_ms / step * step + step - 1,
                    missing_up_to_ms: known.missing_up_to_ms,
                    keyed: known.keyed,
                });
            }
        }
        Ok(vec![])
    })?;
    Ok((all, lost))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LogFsStore, Policy as StreamPolicy};
    use serde_json::json;
    use vela_core::LogRecord;

    const T0: u64 = 1_700_000_000_000;
    const ACCESS: EvidenceAccess = EvidenceAccess::Private;

    fn definition() -> View {
        View {
            name: "routes".into(),
            fields: vec!["level".into(), "attributes.route".into()],
            measures: [("attributes.ms".to_owned(), vec![10.0, 100.0])].into(),
            step_ms: 1000,
            retain_seconds: 0,
            max_bytes: 1 << 20,
            max_rows: 1000,
        }
    }

    struct Stream {
        dir: PathBuf,
        store: LogFsStore,
    }
    impl Stream {
        fn new(name: &str, view: &View) -> Self {
            let dir = std::env::temp_dir().join(format!("vela-view-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let policy = StreamPolicy {
                retain_seconds: 3600,
                ..StreamPolicy::default()
            };
            let store = LogFsStore::open(&dir, Some(policy)).unwrap();
            declare(&dir, std::slice::from_ref(view), ACCESS).unwrap();
            Self { dir, store }
        }
        /// A segment with ten records from this second on.
        fn segment(&mut self, second: u64) {
            for i in 0..10 {
                let time = (T0 + second * 1000 + i) * 1_000_000;
                let mut record = LogRecord {
                    time_unix_nano: Some(time),
                    received_unix_nano: time,
                    ..LogRecord::default()
                };
                record
                    .attributes
                    .insert("route".into(), json!(format!("/{}", i % 2)));
                record.attributes.insert("ms".into(), json!(i * 20));
                self.store.write(&record, None).unwrap();
            }
            self.store
                .maintain_report(T0 + second * 1000, true)
                .unwrap();
        }
        fn view(&self) -> PathBuf {
            views(&self.dir)[0].0.clone()
        }
        fn files(&self) -> Files {
            Files::list(&self.view()).unwrap()
        }
        /// All records, by route, and what is wrong.
        fn ask(&self) -> (Vec<serde_json::Value>, Vec<String>) {
            let plan = json!({"version": 1, "group_by": ["r"],
                "fields": {"r": {"attr": "attributes.route", "type": "string"},
                    "ms": {"attr": "attributes.ms", "type": "int"}},
                "reduce": {"n": {"op": "count"}, "sum": {"op": "sum", "expr": "ms"},
                    "h": {"op": "histogram", "expr": "ms", "bounds": [100.0]}}});
            let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
            let pace = super::super::fast();
            let out = super::super::filtered_scan(&self.dir, &plan, &pace, &QuerySpec::default())
                .unwrap();
            let values = out.results.iter().map(|r| {
                json!([
                    r.key,
                    r.values["n"].value,
                    r.values["sum"].value,
                    r.values["h"].value["counts"]
                ])
            });
            (values.collect(), out.reasons)
        }
    }
    impl Drop for Stream {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
    fn answer(segments: u64) -> Vec<serde_json::Value> {
        vec![
            json!([
                ["/0"],
                5 * segments,
                400 * segments,
                [3 * segments, 2 * segments]
            ]),
            json!([
                ["/1"],
                5 * segments,
                500 * segments,
                [3 * segments, 2 * segments]
            ]),
        ]
    }

    #[test]
    fn many_parts_without_segments_become_one() {
        let mut stream = Stream::new("merge", &definition());
        for second in 0..70 {
            stream.segment(second);
        }
        assert_eq!(stream.files().parts.len(), 70);
        assert_eq!(stream.ask(), (answer(70), vec![]));
        // All segments go, but for the last ones.
        stream
            .store
            .maintain_report(T0 + 3_600_000 + 66_000, false)
            .unwrap();
        maintain(&stream.dir, ACCESS, T0, &|| false).unwrap();
        let files = stream.files();
        assert_eq!((files.parts.len(), files.merged.len()), (2 + 2 + 4, 64));
        assert_eq!(stream.ask(), (answer(70), vec![]));
        // A larger part has all that the old ones have, with or without them.
        for part in files.merged {
            std::fs::remove_file(stream.view().join(part.file())).unwrap();
        }
        assert_eq!(stream.ask(), (answer(70), vec![]));
        // Nothing is merged or made twice.
        assert_eq!(
            maintain(&stream.dir, ACCESS, T0, &|| false).unwrap(),
            (0, 0)
        );
    }

    #[test]
    fn a_damaged_part_is_read_from_its_segment_and_missed_without() {
        let mut stream = Stream::new("damage", &definition());
        stream.segment(0);
        stream.segment(1);
        let part = stream.view().join(stream.files().parts[0].file());
        let mut bytes = std::fs::read(&part).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        std::fs::write(&part, bytes).unwrap();
        assert_eq!(stream.ask(), (answer(2), vec![]));
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        let (values, reasons) = stream.ask();
        assert_eq!(values, answer(1));
        assert_eq!(reasons, ["1 unreadable or damaged files"]);
    }

    #[test]
    fn what_no_part_has_is_missing_once_it_is_removed() {
        let pruned = ["requested range overlaps pruned data".to_owned()];
        // Too many kinds of records.
        let mut view = definition();
        view.max_rows = 1;
        let mut stream = Stream::new("varied", &view);
        stream.segment(0);
        assert_eq!(report(&stream.dir)[0].skipped, 1);
        assert_eq!(stream.ask(), (answer(1), vec![]));
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        assert_eq!(stream.ask(), (vec![], pruned.to_vec()));

        // A view that is no longer wanted keeps what it has.
        let mut stream = Stream::new("undeclared", &definition());
        stream.segment(0);
        declare(&stream.dir, &[], ACCESS).unwrap();
        stream.segment(1);
        assert_eq!(stream.files().parts.len(), 1);
        assert_eq!(stream.ask(), (answer(2), vec![]));
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        assert_eq!(stream.ask(), (answer(1), pruned.to_vec()));

        // A new view starts with what is still there.
        let mut late = definition();
        late.step_ms = 2000;
        declare(&stream.dir, &[late], ACCESS).unwrap();
        let states = views(&stream.dir);
        assert!(states.iter().all(|(_, s)| s.uncovered_max_ms.is_some()));
    }

    #[test]
    fn a_view_has_its_own_age_and_size() {
        let mut view = definition();
        view.retain_seconds = 60;
        let mut stream = Stream::new("age", &view);
        for second in 0..3 {
            stream.segment(second * 100);
        }
        // Its old parts are gone, and their records still there.
        let files = stream.files();
        assert_eq!((files.parts.len(), files.none.len()), (1, 2));
        assert_eq!(stream.ask(), (answer(3), vec![]));
        assert_eq!(
            maintain(&stream.dir, ACCESS, T0 + 200_000, &|| false).unwrap(),
            (0, 0)
        );
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        let (values, reasons) = stream.ask();
        assert_eq!(values, answer(1));
        assert_eq!(reasons, ["requested range overlaps pruned data"]);
    }

    /// Writes one record with a key, and seals it if wanted.
    fn keyed(stream: &mut Stream, second: u64, key: &str, ms: u64, seal: bool) {
        let time = (T0 + second * 1000) * 1_000_000;
        let mut record = LogRecord {
            time_unix_nano: Some(time),
            received_unix_nano: time,
            ..LogRecord::default()
        };
        let of = &mut record.attributes;
        of.insert("route".into(), json!("/0"));
        of.insert("ms".into(), json!(ms));
        of.insert("vela.key".into(), json!(key));
        stream.store.write(&record, None).unwrap();
        stream.store.maintain_report(T0, seal).unwrap();
    }
    fn total(stream: &Stream) -> (serde_json::Value, serde_json::Value, Vec<String>) {
        let (rows, reasons) = stream.ask();
        assert_eq!(rows.len(), 1, "{reasons:?} {:?}", stream.files().parts);
        (rows[0][1].clone(), rows[0][2].clone(), reasons)
    }

    #[test]
    fn a_part_is_made_again_for_replaced_records() {
        let mut stream = Stream::new("replaced", &definition());
        keyed(&mut stream, 0, "a", 1, false);
        keyed(&mut stream, 0, "b", 10, true);
        let first = stream.files().parts[0];
        assert_eq!(first.replaced, 0);
        // The part no longer fits, also if the later record is in no segment yet.
        keyed(&mut stream, 1, "a", 100, false);
        assert_eq!(stream.files().parts, [first]);
        assert_eq!(total(&stream), (json!(2), json!(110), vec![]));
        keyed(&mut stream, 2, "c", 1000, true);
        assert_eq!(total(&stream), (json!(3), json!(1110), vec![]));
        // After an hour it is made again, and the old one goes.
        let hour_ago = std::time::SystemTime::now() - std::time::Duration::from_mins(61);
        let state = std::fs::File::options()
            .append(true)
            .open(stream.view().join(STATE))
            .unwrap();
        state.set_modified(hour_ago).unwrap();
        maintain(&stream.dir, ACCESS, T0, &|| false).unwrap();
        let parts = stream.files().parts;
        assert!(parts.len() == 2 && parts[0].replaced != 0, "{parts:?}");
        assert_eq!(total(&stream), (json!(3), json!(1110), vec![]));
        assert_eq!(
            maintain(&stream.dir, ACCESS, T0, &|| false).unwrap(),
            (0, 0)
        );
        // An interrupted owner leaves both, and the wrong one can be the first.
        let view = stream.view();
        std::fs::copy(
            view.join(parts[0].file()),
            view.join(
                Name {
                    replaced: 7,
                    ..parts[0]
                }
                .file(),
            ),
        )
        .unwrap();
        assert_eq!(total(&stream), (json!(3), json!(1110), vec![]));
        // All records of a generation can be replaced, and the last ones before it goes.
        keyed(&mut stream, 3, "b", 10_000, false);
        // A removal that stops after the first file goes on with the part as it is.
        before_removal(&stream.dir, 1).unwrap();
        let done = stream.files().parts[0];
        let segments = std::fs::read_dir(&stream.dir).unwrap();
        let mut segments: Vec<_> = segments
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|end| end == "col"))
            .collect();
        segments.sort();
        std::fs::remove_file(&segments[0]).unwrap();
        before_removal(&stream.dir, 1).unwrap();
        assert_eq!(stream.files().parts[0], done);
        std::fs::remove_file(stream.dir.join(layout::idx_name(1))).unwrap();
        stream.store.maintain_report(T0 + 9_000_000, false).unwrap();
        assert_eq!(total(&stream), (json!(3), json!(11_100), vec![]));
        assert!(stream.files().merged.is_empty());
        // Nobody knows the key of a record that is gone.
        keyed(&mut stream, 9000, "a", 5, false);
        assert_eq!(total(&stream).0, json!(4));
        assert!(report(&stream.dir)[0].keyed);
    }

    #[test]
    fn a_part_without_knowledge_of_the_keys_does_not_outlive_its_segment() {
        let mut stream = Stream::new("unknown-keys", &definition());
        keyed(&mut stream, 0, "a", 1, true);
        keyed(&mut stream, 1, "b", 10, true);
        assert_eq!(stream.files().parts.len(), 2);
        // Which records the damaged segment replaces cannot be told.
        let _ = std::fs::remove_dir_all(stream.dir.join("keys"));
        let damaged = std::fs::read_dir(&stream.dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|end| end == "col"))
            .max()
            .unwrap();
        let mut bytes = std::fs::read(&damaged).unwrap();
        let len = bytes.len();
        bytes[8..len / 2].fill(0x55);
        std::fs::write(&damaged, bytes).unwrap();
        crate::cache::forget(&damaged);
        before_removal(&stream.dir, 1).unwrap();
        let files = stream.files();
        let first = files.parts.iter().any(|part| part.first == 1);
        assert!(!first && files.none.contains(&1), "{:?}", files.parts);
    }

    #[test]
    fn definitions_are_checked() {
        let bad = |change: fn(&mut View)| {
            let mut view = definition();
            change(&mut view);
            view.validate().unwrap_err()
        };
        assert!(bad(|v| v.fields.push("ts_ms".into())).contains("ts_ms"));
        assert!(bad(|v| v.fields.push("level".into())).contains("twice"));
        assert!(bad(|v| v.fields.push("attributes.ms".into())).contains("twice"));
        assert!(bad(|v| v.step_ms = 7000).contains("step"));
        assert!(
            bad(|v| {
                v.measures.insert("attributes.x".into(), vec![2.0, 1.0]);
            })
            .contains("increasing")
        );
        // The order of the fields and the limits do not make another view.
        let mut same = definition();
        same.fields.reverse();
        same.retain_seconds = 60;
        assert_eq!(same.key(), definition().key());
        same.step_ms = 2000;
        assert_ne!(same.key(), definition().key());
    }
}
