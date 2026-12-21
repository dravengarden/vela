//! What each block of a sealed segment contains, so that a query reads only the
//! blocks and columns that can match. It comes from the footer of the segment,
//! to which a trusted index is bound.
//! See `docs/design/storage.md`.

#[cfg(test)]
mod tests;

use crate::cache::{self, Identity};
use crate::col::file::{Footer, Reader as ColumnReader, RowTest};
use crate::col::fuse::{Domain, Filter as Fuse, key, pair};
use crate::col::shred::{Column, Part};
use crate::col::{damaged, index, token};
use crate::{SegmentMeta, fs_security, layout};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_core::{QuerySpec, Severity};

#[derive(Debug)]
pub(crate) struct Block {
    stored: usize,
    /// Lines of the generation before this block.
    pub(crate) first_line: u64,
    pub(crate) records: u64,
    pub(crate) min_ts_ms: u64,
    pub(crate) max_ts_ms: u64,
    /// Service, level and number of records.
    pub(crate) counts: Vec<(u32, Severity, u64)>,
    longest: f64,
}

impl Block {
    /// Can a record here have a number of at least `least` under `key`?
    pub(crate) fn can_reach(&self, key: &str, least: &crate::Least) -> bool {
        key != index::LONGEST_KEY || self.longest >= least.get()
    }

    /// Whether all records, or none, are within these inclusive bounds. `None`
    /// means that only some are.
    pub(crate) fn within(&self, from_ms: u64, to_ms: u64) -> Option<bool> {
        if self.max_ts_ms < from_ms || self.min_ts_ms > to_ms {
            Some(false)
        } else {
            (from_ms <= self.min_ts_ms && self.max_ts_ms <= to_ms).then_some(true)
        }
    }
    pub(crate) fn stored_bytes(&self) -> usize {
        self.stored
    }
}

/// The blocks of one segment with a trusted index. Filters are read when needed.
#[derive(Debug)]
pub(crate) struct Blocks {
    payload: PathBuf,
    payload_len: u64,
    /// No id ever changes its definition.
    stable: bool,
    pub(crate) parts: Vec<Block>,
    pub(crate) columns: Arc<Footer>,
    /// Their memory, if the cache keeps them.
    charge: Option<crate::cache::Charge>,
}

impl Blocks {
    /// What the index of a segment says, and its blocks. `None` if it cannot be
    /// trusted.
    pub(crate) fn open(
        dir: &Path,
        n: u64,
        pace: Option<&vela_compute::Pacer>,
    ) -> Option<SegmentMeta> {
        let payload = layout::payload(dir, n);
        // Either can be damaged or replaced on its own.
        let files = Identity::of(&[&payload, &dir.join(layout::idx_name(n))]);
        if let Some(files) = &files
            && let Some(meta) = cache::get(&payload, files)
        {
            return Some(meta);
        }
        let mut meta = Self::read(dir, n, pace)?;
        if let Some(files) = files
            && let Some(blocks) = meta.blocks.as_mut().and_then(Arc::get_mut)
        {
            blocks.charge = cache::charge(blocks.size());
            if blocks.charge.is_some() {
                cache::put(&payload, files, &meta);
            }
        }
        Some(meta)
    }

    /// About how much memory this takes.
    pub(crate) fn size(&self) -> usize {
        let parts = self.parts.iter();
        size_of::<Self>()
            + size_of::<SegmentMeta>()
            + parts
                .map(|part| size_of::<Block>() + part.counts.len() * 16)
                .sum::<usize>()
            + self.columns.size()
    }

    /// The trusted index of a segment, with its footer.
    fn read(dir: &Path, n: u64, pace: Option<&vela_compute::Pacer>) -> Option<SegmentMeta> {
        let payload = layout::payload(dir, n);
        let mut meta = layout::read_index(dir, n, pace)?;
        if meta.meta_checksum != Some(meta.compute_meta_checksum()) {
            return None;
        }
        let (_, stored) = meta.columns_of(&payload)?;
        if let Some(pace) = pace {
            pace.batch(stored.1.len());
        }
        let footer = Footer::decode(stored).ok()?;
        if footer.raw_len != meta.raw_bytes {
            return None;
        }
        let parts = footer.blocks.iter().map(|(counted, _)| Block {
            stored: counted.stored,
            first_line: counted.first_line,
            records: counted.records,
            min_ts_ms: counted.min_ts_ms,
            max_ts_ms: counted.max_ts_ms,
            counts: counted
                .counts
                .iter()
                .map(|&(service, level, count)| {
                    (service, vela_core::severity_from_number(level), count)
                })
                .collect(),
            longest: counted.longest.unwrap_or(f64::NEG_INFINITY),
        });
        let mut known = HashMap::new();
        let mut defined = footer.defined.iter();
        meta.blocks = Some(Arc::new(Self {
            payload,
            payload_len: meta.compressed_bytes,
            stable: defined.all(|&(_, id, def)| known.insert(id, def).is_none_or(|old| old == def)),
            parts: parts.collect(),
            columns: Arc::new(footer),
            charge: None,
        }));
        Some(meta)
    }

    /// Which blocks can hold a record that matches `spec`. Reading filters is
    /// charged to `pace`.
    pub(crate) fn select(
        &self,
        spec: &QuerySpec,
        pace: Option<&vela_compute::Pacer>,
        damaged: &mut bool,
    ) -> Vec<bool> {
        let hints = spec.filter.as_ref().map(vela_core::Filter::index_hints);
        let wanted: Vec<bool> = self
            .services()
            .iter()
            .map(|have| {
                spec.service
                    .as_ref()
                    .is_none_or(|want| vela_core::service_matches(have, want))
                    && hints
                        .as_ref()
                        .and_then(|h| h.services.as_ref())
                        .is_none_or(|wants| wants.contains(have))
            })
            .collect();
        let min_level = spec.min_level.max(hints.as_ref().and_then(|h| h.min_level));
        let keep: Vec<bool> = self
            .parts
            .iter()
            .map(|b| {
                spec.from_ms.is_none_or(|from| b.max_ts_ms >= from)
                    && spec.to_ms.is_none_or(|to| b.min_ts_ms <= to)
                    && b.counts.iter().any(|&(service, level, _)| {
                        wanted[service as usize] && min_level.is_none_or(|min| level >= min)
                    })
            })
            .collect();
        self.filtered(&Wanted::new(spec, hints.as_ref()), keep, pace, damaged)
    }

    /// Those blocks of `keep` whose filters may have what is `wanted`.
    fn filtered(
        &self,
        wanted: &Wanted,
        mut keep: Vec<bool>,
        pace: Option<&vela_compute::Pacer>,
        damaged: &mut bool,
    ) -> Vec<bool> {
        let footer = &self.columns;
        let number = |path: &str| footer.path(path);
        let paths: Vec<_> = wanted.pairs.iter().map(|pair| number(&pair.0)).collect();
        let mut reader = None;
        for (keep, (_, parts)) in keep.iter_mut().zip(&footer.blocks) {
            if !*keep {
                continue;
            }
            // The directory of paths costs no read.
            let mut pairs = Vec::new();
            if let Some(directory) = &parts.paths {
                for (&path, (_, keys)) in paths.iter().zip(&wanted.pairs) {
                    match path.filter(|path| directory.binary_search(path).is_ok()) {
                        None => *keep = false,
                        Some(path) if parts.over_budget.binary_search(&path).is_err() => {
                            pairs.push(keys);
                        }
                        Some(_) => {}
                    }
                }
            }
            let pairs = (index::Kind::Pair, pairs);
            let all = wanted.any.iter().map(|(kind, keys)| (*kind, vec![keys]));
            for (kind, sets) in all.chain([pairs]) {
                if !*keep || sets.is_empty() {
                    continue;
                }
                // Past its deadline, a query reads no more filters: it keeps
                // every block, and reports the exhausted budget anyway.
                if pace.is_some_and(vela_compute::Pacer::expired) {
                    return vec![true; footer.blocks.len()];
                }
                let found = self.filter(&mut reader, parts, kind, pace, |filter| {
                    sets.iter()
                        .all(|keys| keys.iter().any(|&key| filter.has(key)))
                });
                *damaged |= found.is_err();
                *keep = found.unwrap_or(true);
            }
            if *keep && !wanted.text.is_empty() {
                let found = self.filter(&mut reader, parts, index::Kind::Text, pace, |filter| {
                    wanted.text.iter().all(|&key| filter.has(key))
                });
                *damaged |= found.is_err();
                *keep = found.unwrap_or(true);
            }
        }
        keep
    }

    /// What `test` says of a filter. One that is missing excludes nothing, and
    /// neither may one that is damaged.
    fn filter(
        &self,
        reader: &mut Option<ColumnReader>,
        parts: &crate::col::file::Parts,
        kind: index::Kind,
        pace: Option<&vela_compute::Pacer>,
        test: impl Fn(&Fuse<'_>) -> bool,
    ) -> io::Result<bool> {
        let open = match reader {
            Some(open) => open,
            None => reader.insert(self.open_columns()?),
        };
        let Some(bytes) = open.filter(parts, kind as usize)? else {
            return Ok(true);
        };
        if let Some(pace) = pace {
            pace.batch(bytes.len());
        }
        Ok(Fuse::parse(&bytes).is_none_or(|filter| test(&filter)))
    }

    pub(crate) fn services(&self) -> &[String] {
        &self.columns.services
    }

    /// Whether no id ever changes its definition.
    pub(crate) fn is_stable(&self) -> bool {
        self.stable
    }

    /// Open the payload of a columnar segment.
    pub(crate) fn open_columns(&self) -> io::Result<ColumnReader> {
        let file = fs_security::open_regular_file_read(&self.payload)?;
        if file.metadata()?.len() != self.payload_len {
            return Err(damaged());
        }
        Ok(ColumnReader::new(file))
    }

    /// One record for every service and level in `block`, with its count. Only
    /// these two fields are right, and the time is one within the block.
    pub(crate) fn count_rows<'a>(
        &'a self,
        block: &'a Block,
    ) -> impl Iterator<Item = (vela_core::Row, u64)> + 'a {
        block.counts.iter().map(|&(service, level, count)| {
            let mut row = vela_core::LogRecord::default().into_row(None);
            row.service.clone_from(&self.services()[service as usize]);
            row.level = level;
            row.ts_ms = block.min_ts_ms;
            (row, count)
        })
    }

    /// Definitions to decode before block `number`.
    fn definitions_before(&self, number: usize, defined: &mut bool) -> Vec<&str> {
        let all = &self.columns.defined;
        let line = |def: u32| &*self.columns.definitions[def as usize];
        if !self.stable {
            let mut current = BTreeMap::new();
            for &(from, id, def) in all {
                if (from as usize) < number {
                    current.insert(id, def);
                }
            }
            current.into_values().map(line).collect()
        } else if std::mem::replace(defined, true) {
            Vec::new()
        } else {
            // Sealing refuses a record that comes before its definition.
            all.iter().map(|&(_, _, def)| line(def)).collect()
        }
    }

    /// The number of records of each block, if none is kept as a line.
    pub(crate) fn records_in_columns(&self) -> Option<Vec<usize>> {
        let blocks = self.columns.blocks.iter();
        blocks
            .map(|(counted, parts)| (counted.records == parts.rows as u64).then_some(parts.rows))
            .collect()
    }

    pub(crate) fn reader(&self) -> io::Result<BlockReader<'_>> {
        Ok(BlockReader {
            index: self,
            columns: self.open_columns()?,
            raw: Vec::new(),
            defined: false,
        })
    }
}

/// What records have to contain to match a query, as keys of filters.
struct Wanted {
    /// Any key of each.
    any: Vec<(index::Kind, Vec<u64>)>,
    /// Any value of each path.
    pairs: Vec<(String, Vec<u64>)>,
    /// All of these.
    text: Vec<u64>,
}
impl Wanted {
    fn new(spec: &QuerySpec, hints: Option<&vela_core::IndexHints>) -> Self {
        let mut any = Vec::new();
        let mut add = |kind, domain, values: &[String], fold: bool| {
            let key = |value: &String| {
                if fold {
                    // As the ids of records are stored.
                    key(domain, value.to_ascii_lowercase().as_bytes())
                } else {
                    key(domain, value.as_bytes())
                }
            };
            any.push((kind, values.iter().map(key).collect()));
        };
        if let Some(hints) = hints {
            for (kind, domain, values, fold) in [
                (index::Kind::Trace, Domain::Trace, &hints.trace_ids, true),
                (index::Kind::Span, Domain::Span, &hints.span_ids, true),
                (index::Kind::Code, Domain::Code, &hints.codes, false),
                (index::Kind::Code, Domain::Code, &hints.event_names, false),
            ] {
                if let Some(values) = values {
                    add(kind, domain, values, fold);
                }
            }
        }
        if let Some(code) = &spec.code {
            let code = std::slice::from_ref(code);
            add(index::Kind::Code, Domain::Code, code, false);
        }
        let equal = spec.field_equals.iter();
        let equal = equal.map(|(path, value)| (path, std::slice::from_ref(value)));
        let hinted = hints.into_iter().flat_map(|hints| &hints.values);
        let hinted = hinted.map(|(path, values)| (path, &values[..]));
        let pairs = equal.chain(hinted).map(|(path, values)| {
            let keys = values.iter().map(|value| pair(path, value.as_bytes()));
            (path.clone(), keys.collect())
        });
        Self {
            any,
            pairs: pairs.collect(),
            text: spec
                .contains
                .as_deref()
                .map_or_else(Vec::new, token::needle),
        }
    }
}

/// When the content, owner or mode of a file last changed.
pub(crate) fn changed_ms(file: &std::fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (file.ctime() * 1000 + file.ctime_nsec() / 1_000_000).max(0) as u64
    }
    #[cfg(not(unix))]
    {
        file.modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(u64::MAX, |d| d.as_millis() as u64)
    }
}

/// Reads blocks in any order.
pub(crate) struct BlockReader<'a> {
    index: &'a Blocks,
    pub(crate) columns: ColumnReader,
    raw: Vec<u8>,
    defined: bool,
}

/// One verified block.
pub(crate) struct Text<'a> {
    /// Forget earlier definitions first.
    pub(crate) reset: bool,
    /// Definitions to decode before `lines`.
    pub(crate) definitions: Vec<&'a str>,
    pub(crate) lines: &'a str,
    /// Without it, all lines of the block are there.
    pub(crate) numbers: Option<Vec<u32>>,
}

impl BlockReader<'_> {
    /// Lines of a columnar block that are neither records nor definitions,
    /// with the number of records before each.
    pub(crate) fn marks(&mut self, number: usize) -> io::Result<Vec<(usize, String)>> {
        let footer = &self.index.columns;
        let parts = &footer.blocks[number].1;
        if parts.rows == parts.lines {
            return Ok(Vec::new());
        }
        let found = self
            .columns
            .columns(footer, number, |id| id.0 == Part::Other)?;
        let Some((_, Column::Others(others))) = found.first() else {
            return Err(damaged());
        };
        let text = |text: &[u8]| String::from_utf8(text.to_vec()).map_err(|_| damaged());
        let marks = others.unknown();
        marks.map(|(at, mark)| Ok((at, text(mark)?))).collect()
    }

    /// An error concerns this block only.
    pub(crate) fn read(&mut self, number: usize) -> io::Result<Text<'_>> {
        self.read_matching(number, None)
    }

    /// As [`Self::read`], which can leave out records that fail `test`.
    pub(crate) fn read_matching(
        &mut self,
        number: usize,
        test: Option<&RowTest>,
    ) -> io::Result<Text<'_>> {
        self.read_filtered(number, test, None)
    }

    pub(crate) fn read_filtered(
        &mut self,
        number: usize,
        test: Option<&RowTest>,
        keep: Option<crate::col::file::Selection>,
    ) -> io::Result<Text<'_>> {
        let index = self.index;
        let footer = &index.columns;
        self.raw.clear();
        let test = test.filter(|test| test.applies(footer, number));
        let numbers = if let Some(keep) = keep {
            Some(
                self.columns
                    .kept_lines(footer, number, keep, &mut self.raw)?,
            )
        } else if let Some(test) = test {
            let read = self
                .columns
                .matching_lines(footer, number, test, &mut self.raw);
            Some(read?)
        } else {
            self.columns.lines(footer, number, &mut self.raw)?;
            None
        };
        Ok(Text {
            numbers,
            reset: !index.stable,
            definitions: index.definitions_before(number, &mut self.defined),
            lines: std::str::from_utf8(&self.raw).map_err(|_| damaged())?,
        })
    }
}
