//! Read-only `SQLite` sandbox: single-statement validation, authorizer, runtime
//! limits, memory/deadline progress handler, and linear-time `regexp()` function.

use anyhow::{Result, bail};
use regex::RegexBuilder;
use rusqlite::functions::FunctionFlags;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::limits::Limit;
use rusqlite::{Connection, ffi};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use vela_compute::Pacer;

/// Maximum SQL statement length accepted by `vela sql` (64 KiB).
pub const MAX_SQL_LENGTH: usize = 65_536;

/// Maximum `SQLite` cell/row/string value length (4 MiB — accommodates 2 MiB Vela records).
pub const MAX_SQL_VALUE_LENGTH: i32 = 4 * 1024 * 1024;

/// Maximum compiled regular expressions cached per connection.
const MAX_REGEX_CACHE: usize = 64;

/// Shared cancellation / abort telemetry between the `SQLite` progress handler and caller.
pub(crate) struct SandboxGuard {
    pub timed_out: AtomicBool,
    pub memory_exceeded: AtomicBool,
    pub rust_mem_bytes: AtomicUsize,
}

impl SandboxGuard {
    pub fn new() -> Self {
        Self {
            timed_out: AtomicBool::new(false),
            memory_exceeded: AtomicBool::new(false),
            rust_mem_bytes: AtomicUsize::new(0),
        }
    }
}

/// Validate that `sql` is a single non-empty statement (optional trailing `;` allowed)
/// within [`MAX_SQL_LENGTH`], handling SQL string literals, quoted identifiers, and
/// `--` / `/* */` comments.
pub fn validate_single_statement(sql: &str) -> Result<&str> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        bail!("SQL query must not be empty");
    }
    if trimmed.len() > MAX_SQL_LENGTH {
        bail!("SQL query exceeds {MAX_SQL_LENGTH} byte limit");
    }

    let bytes = trimmed.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut saw_semicolon = false;
    let mut saw_token = false;

    while i < len {
        let b = bytes[i];
        // Skip whitespace.
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment `-- ... \n`.
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment `/* ... */`.
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            let mut closed = false;
            while i + 1 < len {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                bail!("unterminated SQL block comment");
            }
            continue;
        }

        if saw_semicolon {
            bail!("only a single read-only SQL statement is permitted");
        }

        if b == b';' {
            saw_semicolon = true;
            i += 1;
            continue;
        }

        saw_token = true;

        // Single-quoted string literal, double-quoted or backtick identifier.
        if b == b'\'' || b == b'"' || b == b'`' {
            let quote = b;
            i += 1;
            let mut closed = false;
            while i < len {
                if bytes[i] == quote {
                    if i + 1 < len && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                bail!("unterminated SQL quoted literal or identifier");
            }
            continue;
        }

        // Bracket-quoted identifier `[col]`.
        if b == b'[' {
            i += 1;
            let mut closed = false;
            while i < len {
                if bytes[i] == b']' {
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                bail!("unterminated SQL bracket identifier");
            }
            continue;
        }

        i += 1;
    }

    if !saw_token {
        bail!("SQL query must contain a SELECT statement");
    }
    Ok(trimmed)
}

/// Register the linear-time `regexp(pattern, text)` scalar function backed by Rust's `regex`
/// crate with bounded pattern compilation and bounded per-connection cache.
pub(crate) fn register_regexp(conn: &Connection) -> Result<()> {
    let cache: Arc<Mutex<HashMap<String, regex::Regex>>> = Arc::new(Mutex::new(HashMap::new()));
    conn.create_scalar_function(
        "regexp",
        2,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        move |ctx| {
            let pattern: Option<String> = ctx.get(0)?;
            let text: Option<String> = ctx.get(1)?;
            let (Some(pattern), Some(text)) = (pattern, text) else {
                return Ok(false);
            };
            let mut guard = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(re) = guard.get(&pattern) {
                return Ok(re.is_match(&text));
            }
            let re = RegexBuilder::new(&pattern)
                .size_limit(256 * 1024)
                .dfa_size_limit(256 * 1024)
                .build()
                .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))?;
            let matched = re.is_match(&text);
            if guard.len() >= MAX_REGEX_CACHE {
                guard.clear();
            }
            guard.insert(pattern, re);
            Ok(matched)
        },
    )?;
    Ok(())
}

/// Apply strict `SQLite` compile/runtime limits, read-only authorizer, and
/// deadline + memory progress handler. Must be called AFTER creating virtual
/// tables, temp views, `PRAGMA temp_store = MEMORY`, and scalar functions.
pub(crate) fn harden_connection(
    conn: &mut Connection,
    pace: Arc<Pacer>,
    deadline: Duration,
    max_memory_bytes: usize,
    guard: Arc<SandboxGuard>,
) -> Result<()> {
    conn.set_limit(
        Limit::SQLITE_LIMIT_SQL_LENGTH,
        i32::try_from(MAX_SQL_LENGTH).unwrap_or(i32::MAX),
    )?;
    conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_SQL_VALUE_LENGTH)?;
    conn.set_limit(Limit::SQLITE_LIMIT_COMPOUND_SELECT, 32)?;
    conn.set_limit(Limit::SQLITE_LIMIT_EXPR_DEPTH, 100)?;
    conn.set_limit(Limit::SQLITE_LIMIT_VDBE_OP, 100_000_000)?;
    conn.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;

    conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Select | AuthAction::Read { .. } | AuthAction::Recursive => {
            Authorization::Allow
        }
        AuthAction::Function { function_name } => {
            if function_name.eq_ignore_ascii_case("load_extension") {
                Authorization::Deny
            } else {
                Authorization::Allow
            }
        }
        _ => Authorization::Deny,
    }))?;

    let started = Instant::now();
    // SAFETY: sqlite3_memory_used is thread-safe and read-only.
    let base_sqlite_mem = unsafe { ffi::sqlite3_memory_used() }.max(0) as usize;
    conn.progress_handler(
        2_000,
        Some(move || {
            if pace.expired() || started.elapsed() >= deadline {
                guard.timed_out.store(true, Ordering::Release);
                return true;
            }
            // SAFETY: sqlite3_memory_used is thread-safe and read-only.
            let cur_sqlite_mem = unsafe { ffi::sqlite3_memory_used() }.max(0) as usize;
            let delta_sqlite = cur_sqlite_mem.saturating_sub(base_sqlite_mem);
            let rust_mem = guard.rust_mem_bytes.load(Ordering::Acquire);
            if delta_sqlite.saturating_add(rust_mem) > max_memory_bytes {
                guard.memory_exceeded.store(true, Ordering::Release);
                return true;
            }
            false
        }),
    )?;

    Ok(())
}
