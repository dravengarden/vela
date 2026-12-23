//! What the tables of one query share: where the store is, limits, and the
//! coverage that the answer reports.

use crate::history::{History, histories};
use datafusion::execution::memory_pool::MemoryPool;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use vela_compute::Pacer;
use vela_core::Coverage;
use vela_fs::MESSAGES;

#[derive(Default)]
struct Evidence {
    sources_tried: BTreeSet<String>,
    any_answered: bool,
    any_partial: bool,
    any_unavailable: bool,
    reasons: Vec<String>,
    /// Tables that have what is gone from another, and since when.
    kept: BTreeMap<String, u64>,
}

pub(crate) struct SqlState {
    pub data_dir: Option<PathBuf>,
    pub dirs: ResolvedDirs,
    /// The time range of the request. It bounds every scan, besides what the query asks.
    pub from_ms: Option<u64>,
    pub to_ms: Option<u64>,
    pub force_redact: bool,
    /// Limits of time, CPU and reading. Every scan checks `pace.expired()`.
    pub pace: Arc<Pacer>,
    /// Large state outside of `DataFusion`'s operators must be reserved here.
    pub memory: Arc<dyn MemoryPool>,
    /// The views of the streams.
    pub histories: Vec<History>,
    evidence: Mutex<Evidence>,
}

impl SqlState {
    pub(crate) fn new(
        data_dir: Option<PathBuf>,
        dirs: ResolvedDirs,
        range: (Option<u64>, Option<u64>),
        force_redact: bool,
        pace: Arc<Pacer>,
        memory: Arc<dyn MemoryPool>,
    ) -> Self {
        Self {
            data_dir,
            histories: histories(&dirs),
            dirs,
            from_ms: range.0,
            to_ms: range.1,
            force_redact,
            pace,
            memory,
            evidence: Mutex::default(),
        }
    }

    /// Whether scans build all rows from whole records. Only tests ask for that,
    /// by the name of the directory, to compare both ways.
    pub(crate) fn by_records(&self) -> bool {
        cfg!(test) && (self.data_dir.as_ref()).is_some_and(|dir| dir.ends_with("by-records"))
    }

    fn evidence(&self) -> MutexGuard<'_, Evidence> {
        self.evidence.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A scan of `logs`, `traces` or `metrics` began.
    pub(crate) fn note_source_tried(&self, source: &str) {
        self.evidence().sources_tried.insert(source.to_owned());
    }

    /// The request names directories of one kind and no store that has the others.
    /// Then nothing is known of the others, which is not the same as empty.
    pub(crate) fn not_given(&self, source: &str) -> Option<String> {
        (self.data_dir.is_none() && self.dirs.store_exists).then(|| {
            format!("no {source} in the given directories; name a data directory to read them")
        })
    }

    /// A scan could read the store, if only to find nothing.
    pub(crate) fn note_answered(&self) {
        self.evidence().any_answered = true;
    }

    pub(crate) fn note_partial(&self, reasons: Vec<String>) {
        let mut evidence = self.evidence();
        evidence.any_partial = true;
        for reason in reasons {
            if !evidence.reasons.contains(&reason) {
                evidence.reasons.push(reason);
            }
        }
    }

    /// Notes which tables have some of a range of a stream whose records are gone.
    pub(crate) fn note_gone(&self, stream: &Path, range: (u64, u64), not: Option<&str>) {
        let kept = crate::history::kept(&self.histories, stream, range, not);
        let mut evidence = self.evidence();
        for (table, since) in kept {
            let known = evidence.kept.entry(table).or_insert(since);
            *known = since.min(*known);
        }
    }

    pub(crate) fn note_unavailable(&self, reason: String) {
        let mut evidence = self.evidence();
        evidence.any_unavailable = true;
        if !reason.is_empty() && !evidence.reasons.contains(&reason) {
            evidence.reasons.push(reason);
        }
    }

    /// Coverage, reasons and sources of the answer.
    pub(crate) fn conclude(&self) -> (Coverage, Vec<String>, Vec<String>) {
        let evidence = self.evidence();
        let coverage = if evidence.sources_tried.is_empty() {
            if evidence.reasons.is_empty() {
                Coverage::Complete
            } else {
                Coverage::Partial
            }
        } else if !evidence.any_answered && evidence.any_unavailable {
            Coverage::Unavailable
        } else if evidence.any_partial || evidence.any_unavailable || !evidence.reasons.is_empty() {
            Coverage::Partial
        } else {
            Coverage::Complete
        };
        let kept = evidence.kept.iter().filter_map(|(table, since)| {
            let table = self
                .histories
                .iter()
                .find(|history| history.table == *table)?;
            Some(table.hint(*since))
        });
        (
            coverage,
            evidence.reasons.iter().cloned().chain(kept).collect(),
            evidence.sources_tried.iter().cloned().collect(),
        )
    }
}

fn discover_subdirs_checked(root: &Path) -> Result<Vec<PathBuf>, String> {
    let entries = std::fs::read_dir(root)
        .map_err(|err| format!("cannot read `{}`: {err}", root.display()))?;
    let mut dirs = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|err| format!("cannot read `{}`: {err}", root.display()))?;
        if entry.file_type().ok().is_some_and(|ft| ft.is_dir()) {
            dirs.push(entry.path());
        }
    }
    dirs.sort();
    Ok(dirs)
}

pub(crate) struct ResolvedDirs {
    pub log_dirs: Vec<PathBuf>,
    pub trace_dirs: Vec<PathBuf>,
    /// The messages of agents, which are no spans.
    pub message_dirs: Vec<PathBuf>,
    pub log_error: Option<String>,
    pub trace_error: Option<String>,
    pub store_exists: bool,
}

pub(crate) fn resolve_dirs(
    data_dir: Option<&Path>,
    explicit_logs: &[PathBuf],
    explicit_traces: &[PathBuf],
) -> ResolvedDirs {
    let mut log_dirs = explicit_logs.to_vec();
    let mut trace_dirs = explicit_traces.to_vec();
    let mut log_error = None;
    let mut trace_error = None;
    let mut store_exists = !log_dirs.is_empty() || !trace_dirs.is_empty();

    if let Some(root) = data_dir {
        match std::fs::read_dir(root) {
            Ok(_) => {
                store_exists = true;
                if log_dirs.is_empty() {
                    let logs_root = root.join("logs");
                    match std::fs::metadata(&logs_root) {
                        Ok(m) if m.is_dir() => match discover_subdirs_checked(&logs_root) {
                            Ok(found) => log_dirs = found,
                            Err(err) => log_error = Some(err),
                        },
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            if root.join("policy.json").is_file() {
                                log_dirs.push(root.to_path_buf());
                            }
                        }
                        Err(e) => {
                            log_error =
                                Some(format!("cannot access `{}`: {e}", logs_root.display()));
                        }
                    }
                }
                if trace_dirs.is_empty() {
                    let traces_root = root.join("traces");
                    match std::fs::metadata(&traces_root) {
                        Ok(m) if m.is_dir() => match discover_subdirs_checked(&traces_root) {
                            Ok(found) => trace_dirs = found,
                            Err(err) => trace_error = Some(err),
                        },
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            trace_error =
                                Some(format!("cannot access `{}`: {e}", traces_root.display()));
                        }
                    }
                }
            }
            Err(e) => {
                let msg = format!("cannot access `{}`: {e}", root.display());
                if log_dirs.is_empty() {
                    log_error = Some(msg.clone());
                }
                if trace_dirs.is_empty() {
                    trace_error = Some(msg);
                }
            }
        }
    }
    log_dirs.sort();
    log_dirs.dedup();
    trace_dirs.sort();
    trace_dirs.dedup();
    let name = |dir: &Path| dir.file_name()?.to_str().map(str::to_owned);
    let of_messages = |dir: &PathBuf| name(dir).is_some_and(|name| name.starts_with(MESSAGES));
    let (mut message_dirs, trace_dirs): (Vec<_>, Vec<_>) =
        trace_dirs.into_iter().partition(of_messages);
    // Those of streams that are named one by one.
    let beside = |dir: &PathBuf| Some(dir.with_file_name(format!("{MESSAGES}{}", name(dir)?)));
    message_dirs.extend(
        trace_dirs
            .iter()
            .filter_map(beside)
            .filter(|dir| dir.is_dir()),
    );
    message_dirs.sort();
    message_dirs.dedup();
    ResolvedDirs {
        log_dirs,
        trace_dirs,
        message_dirs,
        log_error,
        trace_error,
        store_exists,
    }
}
