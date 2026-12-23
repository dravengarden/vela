//! A view of a stream as a table: rows for all of its records, those that are gone
//! and those that are still there, each record in one row.

use super::{
    DIR, Files, Listed, Name, Origin, Rows, State, Table, View, Wanted, generation, unreadable,
};
use crate::compute::streams::{File, project_active};
use crate::compute::{Forward, Scope, project_file, reasons};
use crate::{FsError, layout};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use vela_compute::{Pacer, RowSlots};
use vela_core::QuerySpec;

/// Kinds of records of a file that wait for more of the same.
const ROWS: usize = 8192;

/// The definition of a view that a stream has.
#[derive(Debug, Clone)]
pub struct Known {
    /// The same for definitions whose tables are the same.
    pub key: String,
    pub view: View,
    /// Whether the server still wants it.
    pub active: bool,
}

/// The views of a stream, and how many there are that cannot be read.
#[must_use]
pub fn known(stream: &Path) -> (Vec<Known>, usize) {
    let known = super::views(stream).into_iter().map(|(_, state)| Known {
        key: state.view.key(),
        active: state.active,
        view: state.view,
    });
    (known.collect(), unreadable(stream).len())
}

/// A view of one stream when a query began, for a range of whole steps.
pub struct Kept {
    stream: PathBuf,
    dir: PathBuf,
    view: View,
    from_ms: u64,
    to_ms: u64,
    files: Vec<File>,
    pieces: Vec<Piece>,
    unlisted: usize,
    keys: Vec<String>,
}

/// Something that has records which no other has.
enum Piece {
    /// A part, and the file with the same records if it is still there.
    Part(Name, Option<usize>),
    File(usize),
}

impl Kept {
    /// The view with this key, for all steps that have a part of the range. `None` if
    /// the stream has no such view.
    pub fn open(
        stream: &Path,
        key: &str,
        (from_ms, to_ms): (u64, u64),
        pace: &Pacer,
    ) -> Result<Option<Self>, FsError> {
        let dir = stream.join(DIR).join(key);
        let Some(State { view, .. }) = State::read(&dir) else {
            return Ok(None);
        };
        let step = view.step_ms;
        let from_ms = from_ms - from_ms % step;
        let to_ms = (to_ms - to_ms % step).saturating_add(step - 1);

        // The records first: of those that are not there, a part has them.
        let listing = layout::list_for_query(stream, Some(pace))?;
        let unlisted = listing.unreadable;
        let mut found = crate::scan::files_from_parts(listing.segments, listing.actives);
        let keys = crate::keys::resolve_for_files(stream, &mut found, unlisted, None, pace);
        let files: Vec<File> = (found.into_iter().enumerate())
            .map(|(number, file)| File::new(number, file))
            .collect();
        let parts = Files::list(&dir)?.parts;
        let mut present: std::collections::BTreeSet<u64> =
            files.iter().filter_map(|f| generation(&f.path)).collect();
        // One that went away since is in the listing, and one that is new is not.
        present.extend(layout::store_names(stream)?.into_iter().map(|(n, _)| n));
        let segments = files.iter().filter_map(|file| {
            let meta = file.meta.as_ref()?;
            let replaced = super::replaced(meta, &file.current);
            Some((generation(&file.path)?, (meta, replaced)))
        });
        let listed = Listed {
            segments: segments.collect(),
            present,
            history_only: false,
        };

        let within = |min_ms: u64, max_ms: u64| min_ms <= to_ms && from_ms <= max_ms;
        let mut pieces = Vec::new();
        let mut done = vec![false; files.len()];
        for part in parts {
            let Some(origin) = listed.origin(part) else {
                continue;
            };
            let same =
                |file: &File| file.meta.is_some() && generation(&file.path) == Some(part.first);
            let file = match origin {
                Origin::Gone => None,
                Origin::Segment(_) => files.iter().position(same),
            };
            if let Some(file) = file {
                done[file] = true;
            }
            if within(part.min_ms, part.max_ms) {
                pieces.push(Piece::Part(part, file));
            }
        }
        for (number, file) in files.iter().enumerate() {
            let outside =
                (file.meta.as_ref()).is_some_and(|meta| !within(meta.min_ts_ms, meta.max_ts_ms));
            if !done[number] && !outside {
                pieces.push(Piece::File(number));
            }
        }
        Ok(Some(Self {
            stream: stream.to_path_buf(),
            dir,
            view,
            from_ms,
            to_ms,
            files,
            pieces,
            unlisted,
            keys: keys.reasons(),
        }))
    }

    /// The first and the last millisecond of its steps.
    #[must_use]
    pub fn range(&self) -> (u64, u64) {
        (self.from_ms, self.to_ms)
    }

    /// How many pieces there are, which can be read in any order and by any thread.
    #[must_use]
    pub fn pieces(&self) -> usize {
        self.pieces.len()
    }

    /// Shows `visit` the tables of a piece, which can have steps outside of the range.
    /// Returns whether it was intact.
    pub fn read(
        &self,
        piece: usize,
        wanted: &Wanted,
        pace: &Pacer,
        visit: &mut dyn FnMut(&Table) -> ControlFlow<()>,
    ) -> bool {
        match self.pieces[piece] {
            Piece::Part(name, file) => {
                let live = file.and_then(|file| self.files[file].meta.as_ref());
                let origin = live.map_or(Origin::Gone, Origin::Segment);
                let table = super::read_part(&self.dir, name, &self.view, wanted, origin, pace);
                match (table, file) {
                    (Some(table), _) => {
                        let _ = visit(&table);
                        true
                    }
                    (None, Some(file)) if !pace.expired() => self.records(file, pace, visit),
                    (None, _) => pace.expired(),
                }
            }
            Piece::File(file) => self.records(file, pace, visit),
        }
    }

    /// The same from the records of a file.
    fn records(
        &self,
        file: usize,
        pace: &Pacer,
        visit: &mut dyn FnMut(&Table) -> ControlFlow<()>,
    ) -> bool {
        let file = &self.files[file];
        let plan = self.view.projection();
        let spec = QuerySpec {
            from_ms: Some(self.from_ms),
            to_ms: Some(self.to_ms),
            ..QuerySpec::default()
        };
        let what = Scope {
            spec: &spec,
            filters: false,
            counted: false,
        };
        let mut rows = Rows::default();
        let mut stopped = false;
        let mut push = Forward(|t, row: &mut RowSlots| {
            if stopped {
                return;
            }
            rows.add(&self.view, t, &row.0);
            if rows.len() >= ROWS {
                let table = std::mem::take(&mut rows).table(&self.view);
                stopped = visit(&table).is_break();
            }
        });
        let intact = if file.meta.is_some() {
            project_file(&file.whole(), &plan, pace, what, &mut push)
        } else {
            project_active(file, &plan, pace, what, &mut push)
        };
        if !stopped && rows.len() > 0 {
            let _ = visit(&rows.table(&self.view));
        }
        intact || pace.expired()
    }

    /// What is missing, given how many pieces were not intact.
    #[must_use]
    pub fn reasons(&self, damaged: usize) -> Vec<String> {
        let bad = self.unlisted + damaged;
        let mut all = reasons(&self.stream, bad, self.from_ms, Some(&self.dir));
        all.extend(self.keys.iter().cloned());
        all
    }
}
