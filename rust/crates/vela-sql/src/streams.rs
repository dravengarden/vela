//! The tables `logs`, `spans` and `messages`. A scan reads the committed files of each
//! stream on a blocking thread and sends the rows on in small batches.

mod columns;
mod conditions;
mod copies;
mod json;
mod pushdown;
mod rows;
mod scan;
mod sides;
#[cfg(test)]
mod tests;
pub(crate) mod times;
mod units;

use crate::state::SqlState;
use anyhow::Result;
use async_trait::async_trait;
use columns::Column;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use pushdown::Pushed;
use scan::StreamScan;
pub(crate) use sides::sides;
use std::fmt;
use std::sync::Arc;
pub(crate) use units::{Gate, Place};

pub(crate) fn register(
    ctx: &SessionContext,
    state: &Arc<SqlState>,
    gate: &Arc<Gate>,
) -> Result<()> {
    for signal in [Signal::Logs, Signal::Spans, Signal::Messages] {
        let table = StreamTable {
            state: Arc::clone(state),
            signal,
            gate: Arc::clone(gate),
            schema: columns::schema(signal.columns()),
        };
        ctx.register_table(signal.table(), Arc::new(table))?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Signal {
    Logs,
    Spans,
    /// The messages of agents, each once, and without a time.
    Messages,
}

impl Signal {
    fn table(self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Spans => "spans",
            Self::Messages => "messages",
        }
    }

    /// The name of its directory in the store, and of the source in the answer.
    fn source(self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Spans | Self::Messages => "traces",
        }
    }

    fn columns(self) -> &'static [Column] {
        match self {
            Self::Logs => columns::LOGS,
            Self::Spans => columns::SPANS,
            Self::Messages => columns::MESSAGES,
        }
    }

    /// The times to read for a request with this range.
    fn range(self, from_ms: Option<u64>, to_ms: Option<u64>) -> (Option<u64>, Option<u64>) {
        // A message is written again once a day while a run uses it, so it can
        // be older than the first span of the range, or newer than the last.
        const DAY_MS: u64 = 86_400_000;
        match self {
            Self::Logs | Self::Spans => (from_ms, to_ms),
            Self::Messages => (from_ms.map(|from| from.saturating_sub(DAY_MS)), None),
        }
    }
}

struct StreamTable {
    state: Arc<SqlState>,
    signal: Signal,
    gate: Arc<Gate>,
    schema: SchemaRef,
}

impl fmt::Debug for StreamTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StreamTable({})", self.signal.table())
    }
}

impl StreamTable {
    fn pushed(&self) -> Pushed {
        Pushed::new(
            self.signal.columns(),
            self.signal.range(self.state.from_ms, self.state.to_ms),
            self.state.force_redact,
        )
    }
}

#[async_trait]
impl TableProvider for StreamTable {
    fn schema(&self) -> SchemaRef {
        Arc::<Schema>::clone(&self.schema)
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
            if self.pushed().add(filter) {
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
        let mut pushed = self.pushed();
        for filter in filters {
            pushed.add(filter);
        }
        let all = self.signal.columns();
        let columns = match projection {
            Some(wanted) => wanted.iter().map(|&i| all[i]).collect(),
            None => all.to_vec(),
        };
        // With inexact filters, more rows than the limit may be needed.
        let limit = limit.filter(|_| filters.is_empty());
        let scan = StreamScan::new(
            Arc::clone(&self.state),
            self.signal,
            columns,
            pushed,
            limit,
            session.config().target_partitions(),
            Arc::clone(&self.gate),
        );
        Ok(Arc::new(scan))
    }
}
