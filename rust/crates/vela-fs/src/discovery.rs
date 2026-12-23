//! Read-only discovery for standalone streams and service collections.
use crate::{FsError, fs_security};
use std::{io, path::Path};
use vela_compute::Pacer;

pub fn check_log_root(root: &Path) -> io::Result<()> {
    let mut prefix = std::path::PathBuf::new();
    for component in fs_security::normalize_macos_os_prefix(root).components() {
        prefix.push(component);
        if !prefix.symlink_metadata()?.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("not a directory or symlink refused: {}", prefix.display()),
            ));
        }
    }
    root.read_dir().map(drop)
}

fn stream_marker(dir: &Path, pace: Option<&Pacer>) -> io::Result<bool> {
    for entry in dir.read_dir()? {
        if pace.is_some_and(Pacer::expired) {
            break;
        }
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if (name == "policy.json"
            || name.starts_with("active") && name.ends_with(".jsonl")
            || name.starts_with("seg-")
                && [".col", ".jsonl.zst", ".blocks", ".json"]
                    .iter()
                    .any(|end| name.ends_with(end)))
            && !entry.file_type()?.is_dir()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Begins the names of trace streams that hold the messages of the spans in
/// the stream with the rest of the name. No service has such a stream, and only
/// readers that ask for messages find them.
pub const MESSAGES: &str = "_messages.";

/// Which signal roots to discover under a `vela serve` data directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalFilter {
    All,
    Logs,
    Traces,
}

/// The first stream inside `dir`, when `dir` is not a stream itself. A command
/// for one stream would report an empty one there.
pub fn stream_inside(dir: &Path) -> io::Result<Option<std::path::PathBuf>> {
    if stream_marker(dir, None)? {
        return Ok(None);
    }
    let mut streams = Vec::new();
    for parent in [dir.to_path_buf(), dir.join("logs"), dir.join("traces")] {
        let Ok(entries) = parent.read_dir() else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if entry.file_type().is_ok_and(|kind| kind.is_dir())
                && stream_marker(&path, None).unwrap_or(false)
            {
                streams.push(path);
            }
        }
    }
    Ok(streams.into_iter().min())
}

/// Visit log streams in directory-name order. A failure opening the input itself
/// is fatal. Once a collection is open, preserve evidence from healthy peers.
pub fn visit_log_streams(
    root: &Path,
    pace: Option<&Pacer>,
    visit: impl FnMut(&Path) -> Result<Vec<String>, FsError>,
) -> Result<Vec<String>, FsError> {
    visit_data_streams(root, SignalFilter::Logs, pace, visit)
}

/// Visit streams under a standalone stream, service collection, or `vela serve`
/// data directory (`logs/` and `traces/`), honoring `signal` when `root` is a
/// `vela serve` data directory.
pub fn visit_data_streams(
    root: &Path,
    signal: SignalFilter,
    pace: Option<&Pacer>,
    visit: impl FnMut(&Path) -> Result<Vec<String>, FsError>,
) -> Result<Vec<String>, FsError> {
    Ok(open_data_streams(root, signal, pace, visit)?.issues(|gaps| gaps))
}

/// Streams of which the gaps may be known later than they are visited.
pub(crate) struct Opened<T> {
    streams: Vec<(std::path::PathBuf, Result<T, String>)>,
    /// The root is a stream itself, so that its gaps need no name.
    alone: bool,
    issues: Vec<String>,
}
impl<T> Opened<T> {
    /// The only stream there is.
    pub(crate) fn of(stream: T) -> Self {
        Self {
            streams: vec![(std::path::PathBuf::new(), Ok(stream))],
            alone: true,
            issues: vec![],
        }
    }
    /// What is missing, given the gaps of each stream.
    pub(crate) fn issues(self, mut gaps: impl FnMut(T) -> Vec<String>) -> Vec<String> {
        let mut issues = self.issues;
        for (path, stream) in self.streams {
            match stream.map(&mut gaps) {
                Ok(gaps) if self.alone => issues.extend(gaps),
                Ok(gaps) => {
                    let name = path.display();
                    issues.extend(gaps.into_iter().map(|gap| format!("{name}: {gap}")));
                }
                Err(err) => issues.push(err),
            }
        }
        issues
    }
}

/// [`visit_data_streams`], with the gaps of a stream to be told later.
pub(crate) fn open_data_streams<T>(
    root: &Path,
    signal: SignalFilter,
    pace: Option<&Pacer>,
    mut open: impl FnMut(&Path) -> Result<T, FsError>,
) -> Result<Opened<T>, FsError> {
    check_log_root(root)?;
    if stream_marker(root, pace)? {
        return Ok(Opened::of(open(root)?));
    }
    let is_signal_root = |name: &str| -> io::Result<bool> {
        let sub = root.join(name);
        match sub.symlink_metadata() {
            Ok(meta) if meta.is_dir() => Ok(root.file_name().is_none_or(|n| n != name)
                || matches!(stream_marker(&sub, pace), Ok(false))),
            Ok(_) => Ok(false),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    };
    let has_logs = is_signal_root("logs")?;
    let has_traces = is_signal_root("traces")?;
    let is_data_dir = has_logs || has_traces;
    let bases: Vec<(std::path::PathBuf, bool)> = if is_data_dir {
        let mut v = Vec::new();
        if has_logs && matches!(signal, SignalFilter::All | SignalFilter::Logs) {
            v.push((root.join("logs"), true));
        }
        if has_traces && matches!(signal, SignalFilter::All | SignalFilter::Traces) {
            v.push((root.join("traces"), true));
        }
        v
    } else {
        let collection = root
            .file_name()
            .is_some_and(|n| n == "logs" || n == "traces");
        vec![(root.to_path_buf(), collection)]
    };
    let mut paths = Vec::new();
    let mut skipped = 0;
    let mut bytes = 0usize;
    let mut issues = vec![];
    let any_collection = is_data_dir || bases.iter().any(|(_, c)| *c);
    for (base, collection) in &bases {
        for entry in base.read_dir()? {
            if pace.is_some_and(Pacer::expired) {
                break;
            }
            let Ok(entry) = entry else {
                skipped += 1;
                continue;
            };
            match entry.file_type() {
                Ok(ft) if ft.is_dir() => {
                    if entry
                        .file_name()
                        .as_encoded_bytes()
                        .starts_with(MESSAGES.as_bytes())
                    {
                        continue;
                    }
                    let path = entry.path();
                    if !*collection {
                        match stream_marker(&path, pace) {
                            Ok(false) => continue,
                            Err(_) => {
                                skipped += 1;
                                continue;
                            }
                            Ok(true) => {}
                        }
                    }
                    bytes = bytes.saturating_add(path.as_os_str().len() + 128);
                    if pace.is_some_and(|p| bytes > p.limits.max_memory_bytes / 8) {
                        issues.push("stream discovery memory limit reached".into());
                        break;
                    }
                    paths.push(path);
                }
                Ok(ft) if !ft.is_symlink() => {}
                _ => skipped += 1,
            }
        }
    }
    if skipped > 0 {
        issues.push(format!(
            "{skipped} unreadable or symlinked stream entries skipped"
        ));
    }
    if !any_collection && paths.is_empty() && issues.is_empty() {
        // An empty stream, or one with nothing but orphaned files.
        return Ok(Opened::of(open(root)?));
    }
    paths.sort_unstable();
    let mut streams = Vec::with_capacity(paths.len());
    let mut refused = None;
    for path in paths {
        if pace.is_some_and(|p| !p.batch(0)) {
            break;
        }
        if !fs_security::readable_replay_dir(&path) {
            let issue = format!("{}: unreadable stream or symlink", path.display());
            streams.push((path, Err(issue)));
            continue;
        }
        let stream = open(&path).map_err(|err| match err {
            FsError::UnsupportedFormat(dir) => {
                let issue = format!("{}: {}", dir.display(), crate::UNSUPPORTED);
                refused.get_or_insert(dir);
                issue
            }
            err => format!("{}: {err}", path.display()),
        });
        streams.push((path, stream));
    }
    if let Some(dir) = refused
        && streams.iter().all(|(_, stream)| stream.is_err())
    {
        return Err(FsError::UnsupportedFormat(dir));
    }
    Ok(Opened {
        streams,
        alone: false,
        issues,
    })
}
