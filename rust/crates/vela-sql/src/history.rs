//! The tables `view_<name>`: what the `[[views]]` of the server keep of logs and
//! spans, also of those whose records are still there. A row stands for `records`
//! records that agree in the step of time and in all fields.

mod columns;
mod quantile;
mod scan;
#[cfg(test)]
mod tests;

pub(crate) use quantile::Quantile;

use crate::state::{ResolvedDirs, SqlState, resolve_dirs};
use crate::streams::{Gate, times};
use anyhow::Result;
use async_trait::async_trait;
use columns::Columns;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::temporal_conversions::timestamp_ms_to_datetime;
use datafusion::catalog::{Session, TableProvider};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{
    BinaryExpr, Expr, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::prelude::SessionContext;
use scan::Scan;
use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_fs::compute::views::{self, View};

/// One stream that has a view.
#[derive(Clone, Debug)]
struct Stream {
    dir: PathBuf,
    /// `logs` or `traces`, as the source in the answer.
    signal: &'static str,
    name: String,
    active: bool,
}

/// One definition of a view, with all streams that have it.
#[derive(Debug)]
pub(crate) struct History {
    pub table: String,
    /// The name of the view, which other definitions can have too.
    name: String,
    key: String,
    view: View,
    streams: Vec<Stream>,
}

/// The views of all streams, and their tables. The definition that most streams still
/// use has the name of the view alone. What was kept before a change of the
/// definition is a table too, whose name also has the start of its key.
pub(crate) fn histories(dirs: &ResolvedDirs) -> Vec<History> {
    let mut found: BTreeMap<(String, String), History> = BTreeMap::new();
    let logs = dirs.log_dirs.iter().map(|dir| ("logs", dir));
    let spans = dirs.trace_dirs.iter().map(|dir| ("traces", dir));
    for (signal, dir) in logs.chain(spans) {
        for known in views::known(dir).0 {
            let name = known.view.plain_name();
            let history = found
                .entry((name.clone(), known.key.clone()))
                .or_insert_with(|| History {
                    table: String::new(),
                    name,
                    key: known.key,
                    view: known.view,
                    streams: Vec::new(),
                });
            history.streams.push(Stream {
                dir: dir.clone(),
                signal,
                name: (dir.file_name())
                    .map_or_else(String::new, |name| name.to_string_lossy().into_owned()),
                active: known.active,
            });
        }
    }
    let mut all: Vec<_> = found.into_values().collect();
    let rank = |history: &History| {
        let active = history.streams.iter().filter(|s| s.active).count();
        let rest = (active, history.streams.len());
        (history.name.clone(), std::cmp::Reverse(rest))
    };
    all.sort_by_key(rank);
    let mut last = None;
    for history in &mut all {
        let first = last.as_ref() != Some(&history.name);
        history.table = if first {
            format!("view_{}", history.name)
        } else {
            format!("view_{}_{}", history.name, &history.key[..6])
        };
        last = Some(history.name.clone());
    }
    all
}

impl History {
    /// What to say to somebody who asked for records that are gone.
    pub(crate) fn hint(&self, since_ms: u64) -> String {
        let columns = Columns::of(&self.view);
        let fields = columns.names();
        format!(
            "older records are gone, but {} has their numbers since {} by {} (sum(records), see DESCRIBE)",
            self.table,
            date(since_ms),
            if fields.is_empty() {
                "time".to_owned()
            } else {
                fields.join(", ")
            }
        )
    }
}

fn date(ms: u64) -> String {
    i64::try_from(ms)
        .ok()
        .and_then(timestamp_ms_to_datetime)
        .map_or_else(|| format!("{ms} ms"), |time| format!("{time} UTC"))
}

/// The tables that have something of this range of a stream from before its oldest
/// records, and since when. `not` is one that was asked already.
pub(crate) fn kept(
    all: &[History],
    stream: &Path,
    (from_ms, to_ms): (u64, u64),
    not: Option<&str>,
) -> Vec<(String, u64)> {
    let has_stream = |history: &&History| {
        history.streams.iter().any(|s| s.dir == stream) && not != Some(&history.table)
    };
    let all: Vec<_> = all.iter().filter(has_stream).collect();
    if all.is_empty() {
        return Vec::new();
    }
    let gone = vela_fs::pruned_watermark(stream).unwrap_or(u64::MAX);
    let reports = views::report(stream);
    let since = |history: &&History| {
        let of = reports.iter().find(|r| r.view.key() == history.key)?;
        let since = of.from_ms.map(|ms| ms - ms % of.view.step_ms)?;
        (since <= gone.min(to_ms) && of.to_ms? >= from_ms).then(|| (history.table.clone(), since))
    };
    all.iter().filter_map(since).collect()
}

/// The table for a view of a stream in this directory. `None` if there is none.
pub fn history_table(root: &Path) -> impl Fn(&str, &str) -> Option<String> + use<> {
    let all = histories(&resolve_dirs(Some(root), &[], &[]));
    move |view: &str, key: &str| {
        let name = views::plain(view);
        let found = all.iter().find(|h| h.name == name && h.key == key);
        found.map(|history| history.table.clone())
    }
}

/// The tables of the views in a data directory, as `--schema` shows them. Empty if
/// there are none.
#[must_use]
pub fn history_ddl(data_dir: Option<&Path>, log_dirs: &[PathBuf]) -> String {
    let mut out = String::new();
    for history in histories(&resolve_dirs(data_dir, log_dirs, &[])) {
        let step = history.view.step_ms;
        let _ = write!(
            out,
            "\n-- [[views]] {:?} of this data directory: steps of {step} ms.\nCREATE TABLE {} (\n",
            history.view.name, history.table
        );
        let columns = Columns::of(&history.view);
        for (i, field) in columns.schema.fields().iter().enumerate() {
            let end = if i + 1 < columns.schema.fields().len() {
                ","
            } else {
                ""
            };
            let _ = writeln!(
                out,
                "    {} {}{end}  -- {}",
                field.name(),
                columns.sql_type(i),
                columns.about(i)
            );
        }
        out.push_str(");\n");
    }
    out
}

pub(crate) fn register(
    ctx: &SessionContext,
    state: &Arc<SqlState>,
    gate: &Arc<Gate>,
) -> Result<()> {
    for (number, history) in state.histories.iter().enumerate() {
        let table = Table {
            state: Arc::clone(state),
            gate: Arc::clone(gate),
            number,
            columns: Arc::new(Columns::of(&history.view)),
        };
        ctx.register_table(history.table.as_str(), Arc::new(table))?;
    }
    Ok(())
}

struct Table {
    state: Arc<SqlState>,
    gate: Arc<Gate>,
    /// Its place in the histories of the state.
    number: usize,
    columns: Arc<Columns>,
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.state.histories[self.number].table)
    }
}

/// `signal` or `stream` equal to a text.
fn equal(filter: &Expr) -> Option<(&str, &str)> {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = filter
    else {
        return None;
    };
    let pair = |column: &'_ Expr| match column {
        Expr::Column(column) if ["signal", "stream"].contains(&column.name()) => {
            Some(if column.name() == "signal" {
                "signal"
            } else {
                "stream"
            })
        }
        _ => None,
    };
    let text = |value: &'_ Expr| -> bool {
        matches!(value, Expr::Literal(value, _) if value.try_as_str().flatten().is_some())
    };
    let (column, value) = if text(right) {
        (pair(left)?, right)
    } else if text(left) {
        (pair(right)?, left)
    } else {
        return None;
    };
    match value.as_ref() {
        Expr::Literal(value, _) => Some((column, value.try_as_str().flatten()?)),
        _ => None,
    }
}

#[async_trait]
impl TableProvider for Table {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.columns.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Filters only save reading: `DataFusion` checks each of them again.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        let support = |filter: &&Expr| {
            if equal(filter).is_some() || times::range(filter).is_some() {
                TableProviderFilterPushDown::Inexact
            } else {
                TableProviderFilterPushDown::Unsupported
            }
        };
        Ok(filters.iter().map(support).collect())
    }

    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let history = &self.state.histories[self.number];
        // Steps that have a part of the range of the request are whole.
        let step = history.view.step_ms;
        let from = self.state.from_ms.unwrap_or(0);
        let mut range = times::Range {
            from: from - from % step,
            to: self.state.to_ms.unwrap_or(u64::MAX),
        };
        let mut streams: Vec<&Stream> = history.streams.iter().collect();
        for filter in filters {
            if let Some((column, text)) = equal(filter) {
                streams.retain(|stream| match column {
                    "signal" => stream.signal == text,
                    _ => stream.name == text,
                });
            } else if let Some(times) = times::range(filter) {
                range = range.and(times);
            }
        }
        let projection = match projection {
            Some(columns) => columns.to_vec(),
            None => (0..self.columns.schema.fields().len()).collect(),
        };
        let scan = Scan::open(
            Arc::clone(&self.state),
            Arc::clone(&self.gate),
            self.number,
            &streams,
            range,
            Arc::clone(&self.columns),
            projection,
        )?;
        let schema = Arc::clone(&scan.schema);
        let partitions = scan.partitions(session.config().target_partitions());
        // The filters are checked again above, so a limit would count too many rows.
        let limit = limit.filter(|_| filters.is_empty());
        let plan = StreamingTableExec::try_new(schema, partitions, None, [], false, limit)?;
        Ok(Arc::new(plan))
    }
}
