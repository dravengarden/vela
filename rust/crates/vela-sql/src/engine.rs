//! Runs one statement: a session without files, DDL or settings, a memory pool,
//! a deadline, and rows as JSON.

use crate::deadline::{Deadline, StopJoins};
use crate::state::{SqlState, resolve_dirs};
use crate::{SqlOutput, SqlRequest, history, late, metrics, stats, streams, syntax, views};
use anyhow::{Context as _, Result, anyhow, bail};
use datafusion::arrow::array::{Array, AsArray as _, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::arrow::json::writer::{EncoderOptions, make_encoder};
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use futures::StreamExt as _;
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};
use vela_core::protocol::OutputEncoding;

/// Most operators and words of one statement. Planning takes time with the
/// square of their number, no deadline can stop it, and a deep expression can
/// overflow the stack, which would end the process.
const MAX_OPERATORS: usize = 500;
const MAX_WORDS: usize = 2_500;
/// For the thread that plans. Only what is used takes memory.
const PLAN_STACK: usize = 64 << 20;
const WORKER_STACK: usize = 16 << 20;

/// How long after the answer the last scan ends.
const SCANS_END: Duration = Duration::from_secs(1);

/// What an agent can do about an answer that ran out of time.
const OUT_OF_TIME: &str = "out of time: the rows are only what was ready by then, and may be none; \
    narrow ts_ms or trace_id, read fewer columns, or allow more time";

/// Longest statement.
const MAX_SQL_LENGTH: usize = 65_536;

/// Refuses what would take too long to plan. Values in a list are free.
fn check_size(sql: &str) -> Result<()> {
    if sql.len() > MAX_SQL_LENGTH {
        bail!("SQL query exceeds {MAX_SQL_LENGTH} byte limit");
    }
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize();
    let tokens = tokens.map_err(|e| anyhow!("SQL error: {e}"))?;
    let (mut operators, mut words) = (0, 0);
    for token in tokens {
        match token {
            Token::Whitespace(_)
            | Token::Comma
            | Token::Period
            | Token::Number(..)
            | Token::SingleQuotedString(_) => {}
            Token::Word(word) => match word.keyword {
                Keyword::AND
                | Keyword::OR
                | Keyword::NOT
                | Keyword::UNION
                | Keyword::EXCEPT
                | Keyword::INTERSECT => operators += 1,
                _ => words += 1,
            },
            Token::LParen | Token::RParen => words += 1,
            _ => operators += 1,
        }
    }
    if operators > MAX_OPERATORS || words > MAX_WORDS {
        bail!(
            "SQL query is too complex: {operators} operators (at most {MAX_OPERATORS}), \
             {words} words (at most {MAX_WORDS}); use IN (...) for long lists of values"
        );
    }
    Ok(())
}

async fn session(state: &Arc<SqlState>, deadline: &Deadline) -> Result<SessionContext> {
    let config = SessionConfig::new()
        .with_target_partitions(state.pace.limits.max_threads.clamp(1, 8))
        .with_information_schema(true);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&state.memory))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    let session = SessionStateBuilder::new_with_default_features()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_physical_optimizer_rules(views::through(streams::sides(late::rules())))
        .with_physical_optimizer_rule(Arc::new(StopJoins::new(deadline.clone())))
        .build();
    let mut ctx = SessionContext::new_with_state(session);
    datafusion_functions_json::register_all(&mut ctx)?;
    let gate = streams::Gate::new(state.pace.limits.max_threads);
    streams::register(&ctx, state, &gate).context("register logs and spans")?;
    history::register(&ctx, state, &gate).context("register the history of logs and spans")?;
    metrics::register(&ctx, state).context("register metrics")?;
    stats::register(&ctx, state).context("register statistics")?;
    views::register(&ctx, &state.memory).await?;
    Ok(ctx)
}

/// Runs one read-only statement against the local store.
pub fn execute_sql(req: SqlRequest) -> Result<SqlOutput> {
    let sql = req.sql.trim();
    if sql.is_empty() {
        bail!("SQL query must not be empty");
    }
    check_size(sql)?;
    let dirs = resolve_dirs(req.data_dir.as_deref(), &req.log_dirs, &req.trace_dirs);
    let mut pace = req.pace;
    // Scans look at the clock of `pace`. It ends them soon after nobody waits
    // for the answer, but not before, or a count could be one of the rows that
    // were read by then.
    let left = pace.remaining(req.deadline);
    let wall = pace.limits.max_wall_ms.map(Duration::from_millis);
    let last = (wall.unwrap_or(req.deadline) + SCANS_END).as_millis();
    pace.limits.max_wall_ms = u64::try_from(last).ok();
    let limit = pace.limits.max_memory_bytes.max(16 << 20);
    let memory: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let state = Arc::new(SqlState::new(
        req.data_dir.clone(),
        dirs,
        (req.from_ms, req.to_ms),
        req.force_redact,
        Arc::new(pace),
        memory,
    ));
    let deadline = Deadline {
        end: Instant::now() + left,
        pace: Arc::clone(&state.pace),
    };
    let limits = Limits {
        rows: req.max_rows.max(1),
        bytes: req.max_bytes.max(256),
        encoding: req.encoding,
    };
    // A thread of its own: the caller may be inside another runtime.
    let answer = std::thread::scope(|scope| {
        let run = || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(state.pace.limits.max_threads.clamp(1, 8))
                .thread_stack_size(WORKER_STACK)
                .enable_time()
                .build()?;
            let answer = runtime.block_on(run(sql, &state, &limits, &deadline));
            // Scans end by themselves once their receiver is gone.
            runtime.shutdown_timeout(Duration::from_secs(1));
            answer
        };
        let thread = std::thread::Builder::new().stack_size(PLAN_STACK);
        thread
            .spawn_scoped(scope, run)
            .map(std::thread::ScopedJoinHandle::join)
    });
    let answer = answer
        .context("start the SQL engine")?
        .map_err(|_| anyhow!("the SQL engine failed unexpectedly"))??;
    let (coverage, reasons, sources_tried) = state.conclude();
    Ok(SqlOutput {
        columns: answer.columns,
        rows: answer.rows,
        encoding: req.encoding,
        coverage,
        truncated: answer.truncated,
        reasons,
        sources_tried,
    })
}

struct Limits {
    rows: usize,
    bytes: usize,
    encoding: OutputEncoding,
}

#[derive(Default)]
struct Answer {
    columns: Vec<String>,
    rows: Vec<Value>,
    truncated: bool,
}

async fn run(
    sql: &str,
    state: &Arc<SqlState>,
    limits: &Limits,
    deadline: &Deadline,
) -> Result<Answer> {
    let mut answer = Answer::default();
    let end = tokio::time::sleep_until(deadline.end.into());
    let done = tokio::select! {
        result = collect(sql, state, limits, deadline, &mut answer) => Some(result),
        () = end => None,
    };
    match done {
        Some(Ok(())) if !deadline.passed() => {}
        Some(Err(error)) if !deadline.passed() => return Err(error),
        // Out of time. What was read so far stays, marked as a part.
        _ => {
            answer.truncated = true;
            state.note_partial(vec![vela_compute::EXHAUSTED.into(), OUT_OF_TIME.into()]);
        }
    }
    Ok(answer)
}

async fn collect(
    sql: &str,
    state: &Arc<SqlState>,
    limits: &Limits,
    deadline: &Deadline,
    answer: &mut Answer,
) -> Result<()> {
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    let ctx = session(state, deadline).await?;
    let frame = async {
        let session = ctx.state();
        let dialect = session.config_options().sql_parser.dialect;
        let statement = session.sql_to_statement(sql, &dialect)?;
        if let Err(ignored) = syntax::check(&statement) {
            return Ok(Err(ignored));
        }
        let plan = session.statement_to_plan(statement).await?;
        options.verify_plan(&plan)?;
        ctx.execute_logical_plan(plan).await.map(Ok)
    };
    let frame = frame.await.map_err(|e| explain(&e, state))??;
    let fields = frame.schema().fields();
    answer.columns = fields.iter().map(|f| f.name().clone()).collect();
    if limits.encoding == OutputEncoding::Objects {
        let mut seen = HashSet::new();
        for column in &answer.columns {
            if !seen.insert(column) {
                bail!(
                    "duplicate column name `{column}` in encoding='objects'; alias columns with AS or use encoding='rows'"
                );
            }
        }
    }
    let mut stream = frame
        .execute_stream()
        .await
        .map_err(|e| explain(&e, state))?;
    let mut used = 64 + answer.columns.iter().map(|c| c.len() + 4).sum::<usize>();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|e| explain(&e, state))?;
        for values in rows(&batch)? {
            if answer.rows.len() >= limits.rows {
                answer.truncated = true;
                return Ok(());
            }
            let row = match limits.encoding {
                OutputEncoding::Rows => Value::Array(values),
                OutputEncoding::Objects => {
                    let names = answer.columns.iter().cloned();
                    Value::Object(names.zip(values).collect::<Map<_, _>>())
                }
            };
            let bytes = serde_json::to_string(&row).map_or(0, |s| s.len() + 2);
            if used + bytes > limits.bytes && !answer.rows.is_empty() {
                answer.truncated = true;
                return Ok(());
            }
            used += bytes;
            answer.rows.push(row);
        }
    }
    Ok(())
}

/// The cells of a batch as JSON, by row.
fn rows(batch: &RecordBatch) -> Result<Vec<Vec<Value>>> {
    let options = EncoderOptions::default();
    let schema = batch.schema();
    let mut out = vec![Vec::with_capacity(batch.num_columns()); batch.num_rows()];
    let mut text = Vec::new();
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        if matches!(field.data_type(), DataType::Union(..)) {
            for (i, row) in out.iter_mut().enumerate() {
                row.push(json_part(column.as_ref(), i)?);
            }
            continue;
        }
        let mut encoder = make_encoder(field, column, &options)?;
        for (i, row) in out.iter_mut().enumerate() {
            row.push(if encoder.is_null(i) {
                Value::Null
            } else {
                text.clear();
                encoder.encode(i, &mut text);
                serde_json::from_slice(&text).unwrap_or(Value::Null)
            });
        }
    }
    Ok(out)
}

/// What `->` gives: a value of any type, with objects and lists as text.
fn json_part(column: &dyn Array, row: usize) -> Result<Value> {
    let union = column.as_union();
    let (id, value) = (union.type_id(row), union.value(row));
    let DataType::Union(fields, _) = union.data_type() else {
        bail!("not a union");
    };
    let nested = fields
        .iter()
        .any(|(other, field)| other == id && matches!(field.name().as_str(), "array" | "object"));
    if nested && let Some(text) = value.as_string_opt::<i32>() {
        return Ok(serde_json::from_str(text.value(0)).unwrap_or(Value::Null));
    }
    let field = Arc::new(Field::new("part", value.data_type().clone(), true));
    let options = EncoderOptions::default();
    let mut encoder = make_encoder(&field, &value, &options)?;
    if encoder.is_null(0) {
        return Ok(Value::Null);
    }
    let mut text = Vec::new();
    encoder.encode(0, &mut text);
    Ok(serde_json::from_slice(&text).unwrap_or(Value::Null))
}

/// What to write instead, for mistakes whose message does not say it.
fn advice(message: &str) -> &'static str {
    const TIMES: &str = "\nts_ms is a number, epoch milliseconds. Write \
        to_timestamp_millis(ts_ms) > now() - INTERVAL '1 hour', \
        or >= TIMESTAMP '2026-01-31T00:00:00'";
    let has = |text| message.contains(text);
    if has("not Struct, Map") {
        "\nJSON columns are text. Write attributes ->> 'key'"
    } else if (has("Int64") && has("Timestamp(")) || (has("cast string") && has("Int64 type")) {
        TIMES
    } else if has("Error during planning: table '") && has("not found") {
        "\nSHOW TABLES lists the tables, DESCRIBE logs the columns of one. Those named view_... \
            are the [[views]] of the server, once they have data"
    } else {
        ""
    }
}

fn explain(error: &DataFusionError, state: &SqlState) -> anyhow::Error {
    if let DataFusionError::ResourcesExhausted(_) = error.find_root() {
        let limit = state.pace.limits.max_memory_bytes.max(16 << 20);
        return anyhow!(
            "SQL query exceeded memory limit ({limit} bytes): join, sort or group fewer rows \
             (narrow ts_ms or trace_id), or allow more memory"
        );
    }
    let message = error.strip_backtrace();
    anyhow!("SQL error: {message}{}", advice(&message))
}

#[cfg(test)]
mod tests;
