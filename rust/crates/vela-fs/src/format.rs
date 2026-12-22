//! Which format a store has. One of another format is neither read nor
//! changed: whatever is in it stays as it is until somebody moves it away.

use crate::{FsError, POLICY_FILE, Policy, fs_security};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::Path;

/// `format` in the policy of a stream.
pub(crate) const FORMAT: u32 = 2;
/// Why a source has none of the records of a stream.
pub const UNSUPPORTED: &str = "unsupported format";

/// `policy.json` of a stream.
#[derive(Serialize, Deserialize)]
pub(crate) struct StoredPolicy<P> {
    format: u32,
    #[serde(flatten)]
    policy: P,
}
impl<P> StoredPolicy<P> {
    pub(crate) fn new(policy: P) -> Self {
        Self {
            format: FORMAT,
            policy,
        }
    }
}

/// Whether a stream with this file has records, or had them.
fn is_content(name: &str) -> bool {
    name.starts_with("active") && name.contains(".jsonl")
        || name.starts_with("seg-")
        || name.starts_with("torn-")
}

/// Whether only another version writes a file of this name. One that was started
/// with a stream of this format leaves such files in it.
fn is_foreign(name: &str) -> bool {
    name == "active.jsonl"
        || name.starts_with("seg-")
            && [".jsonl.zst", ".blocks", ".meta.json"]
                .iter()
                .any(|end| name.ends_with(end))
}

/// Refuse a stream of another format. A directory without any generation is a
/// new stream, or none yet. Only reads.
pub fn check_stream(dir: &Path) -> Result<(), FsError> {
    let entries = match std::fs::read_dir(dir) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    let mut has_content = false;
    for entry in entries {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        if is_foreign(name) {
            return Err(FsError::UnsupportedFormat(dir.to_path_buf()));
        }
        has_content |= is_content(name);
    }
    if !has_content || has_format(dir)? {
        Ok(())
    } else {
        Err(FsError::UnsupportedFormat(dir.to_path_buf()))
    }
}

/// Make `dir` a stream of this format, for tests that write its files.
#[cfg(test)]
pub(crate) fn make_stream(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    let policy = serde_json::to_vec(&StoredPolicy::new(Policy::default())).unwrap();
    std::fs::write(dir.join(POLICY_FILE), policy).unwrap();
}

/// Read the persisted `Policy` of a format-2 stream directory without modifying it.
/// Returns `Ok(None)` if `policy.json` does not exist; returns `Err` on unreadable,
/// corrupt, or non-format-2 policy files so eviction paths can fail closed.
pub fn read_stored_policy(dir: &Path) -> Result<Option<Policy>, FsError> {
    let path = dir.join(POLICY_FILE);
    let bytes = match fs_security::read_regular_file_bounded(&path, 64 << 10) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        bytes => bytes?,
    };
    let stored: StoredPolicy<Policy> = serde_json::from_slice(&bytes)?;
    if stored.format != FORMAT {
        return Err(FsError::UnsupportedFormat(dir.to_path_buf()));
    }
    stored.policy.validate()?;
    Ok(Some(stored.policy))
}

/// Whether `dir`'s persisted `policy.json` marks it as a kept stream (`keep = true`).
/// Returns `Ok(false)` when no `policy.json` exists yet; returns `Err` when `policy.json`
/// is unreadable or invalid so callers fail closed and never evict protected data.
pub fn dir_is_kept(dir: &Path) -> Result<bool, FsError> {
    Ok(read_stored_policy(dir)?.is_some_and(|p| p.keep))
}

/// A policy that cannot be parsed has no format.
fn has_format(dir: &Path) -> io::Result<bool> {
    let bytes = match fs_security::read_regular_file_bounded(&dir.join(POLICY_FILE), 64 << 10) {
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::InvalidData
            ) =>
        {
            return Ok(false);
        }
        bytes => bytes?,
    };
    Ok(serde_json::from_slice::<StoredPolicy<Policy>>(&bytes)
        .is_ok_and(|stored| stored.format == FORMAT && stored.policy.validate().is_ok()))
}

/// Every store under the data directory of a server that has another format.
pub fn unsupported_stores(data_dir: &Path) -> Result<Vec<std::path::PathBuf>, FsError> {
    let mut found = Vec::new();
    for signal in ["logs", "traces"] {
        let entries = match std::fs::read_dir(data_dir.join(signal)) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            entries => entries?,
        };
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            match check_stream(&entry.path()) {
                Err(FsError::UnsupportedFormat(dir)) => found.push(dir),
                checked => checked?,
            }
        }
    }
    if !crate::raw::has_format(data_dir) {
        found.push(data_dir.join(crate::raw::ROOT));
    }
    found.sort_unstable();
    Ok(found)
}
