//! The tables `metric_series` and `metrics`, over one pinned snapshot of the raw
//! metrics per query.

mod catalog;
mod functions;
mod rows;
mod sample;
mod scan;
#[cfg(test)]
mod tests;

use crate::state::SqlState;
use anyhow::Result;
use async_trait::async_trait;
use catalog::Catalog;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{
    BinaryExpr, Expr, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use scan::MetricScan;
use std::fmt;
use std::sync::Arc;
use tokio::sync::OnceCell;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Table {
    Series,
    Samples,
}

impl Table {
    fn name(self) -> &'static str {
        match self {
            Self::Series => "metric_series",
            Self::Samples => "metrics",
        }
    }
}

/// What both tables share, so that a `series_id` means the same in both.
struct Store {
    state: Arc<SqlState>,
    catalog: OnceCell<Arc<Catalog>>,
}

impl Store {
    async fn catalog(&self) -> DfResult<Arc<Catalog>> {
        let open = || async {
            let state = Arc::clone(&self.state);
            tokio::task::spawn_blocking(move || Catalog::open(&state))
                .await
                .map_err(|e| DataFusionError::External(e.into()))?
                .map(Arc::new)
        };
        self.catalog.get_or_try_init(open).await.cloned()
    }
}

struct MetricTable {
    table: Table,
    schema: SchemaRef,
    store: Arc<Store>,
}

impl fmt::Debug for MetricTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.table.name())
    }
}

pub(crate) fn register(ctx: &SessionContext, state: &Arc<SqlState>) -> Result<()> {
    let store = Arc::new(Store {
        state: Arc::clone(state),
        catalog: OnceCell::new(),
    });
    for table in [Table::Series, Table::Samples] {
        let provider = MetricTable {
            table,
            schema: rows::schema(table),
            store: Arc::clone(&store),
        };
        ctx.register_table(table.name(), Arc::new(provider))?;
    }
    functions::register(ctx, state);
    Ok(())
}

#[async_trait]
impl TableProvider for MetricTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        let support = |filter: &&Expr| {
            if by_series(filter) || (self.table == Table::Samples && time_range(filter).is_some()) {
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
        let catalog = self.store.catalog().await?;
        let state = &self.store.state;
        let ms = |ms: u64| i64::try_from(ms).unwrap_or(i64::MAX);
        let mut range = (
            state.from_ms.map_or(0, ms),
            state.to_ms.map_or(i64::MAX, ms),
        );
        let identity = DFSchema::try_from(catalog.identity.schema())?;
        let mut chosen_by = Vec::new();
        for filter in filters {
            if let Some((from, to)) = time_range(filter) {
                range = (range.0.max(from), range.1.min(to));
            } else if by_series(filter)
                && let Ok(filter) = session.create_physical_expr(filter.clone(), &identity)
            {
                chosen_by.push(filter);
            }
        }
        let projection = match projection {
            Some(columns) => columns.to_vec(),
            None => (0..self.schema.fields().len()).collect(),
        };
        Ok(Arc::new(MetricScan::new(
            self.table,
            Arc::clone(state),
            catalog,
            Arc::new(self.schema.project(&projection)?),
            projection,
            range,
            chosen_by,
            // The filters are checked again above, so a limit would count too many rows.
            limit.filter(|_| filters.is_empty()),
        )))
    }
}

/// Whether the filter needs only what the catalog knows of a series.
fn by_series(filter: &Expr) -> bool {
    let columns = filter.column_refs();
    !columns.is_empty()
        && columns
            .iter()
            .all(|c| catalog::IDENTITY.contains(&c.name()))
        && !filter.is_volatile()
}

/// The milliseconds that a filter on `ts_ms` allows, both ends included.
fn time_range(filter: &Expr) -> Option<(i64, i64)> {
    let is_time = |e: &Expr| matches!(e, Expr::Column(c) if c.name() == "ts_ms");
    match filter {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (op, value) = if is_time(left) {
                (*op, integer(right)?)
            } else if is_time(right) {
                (op.swap()?, integer(left)?)
            } else {
                return None;
            };
            match op {
                Operator::Eq => Some((value, value)),
                Operator::GtEq => Some((value, i64::MAX)),
                Operator::Gt => Some((value.saturating_add(1), i64::MAX)),
                Operator::LtEq => Some((i64::MIN, value)),
                Operator::Lt => Some((i64::MIN, value.saturating_sub(1))),
                _ => None,
            }
        }
        Expr::Between(b) if !b.negated && is_time(&b.expr) => {
            Some((integer(&b.low)?, integer(&b.high)?))
        }
        _ => None,
    }
}

fn integer(value: &Expr) -> Option<i64> {
    let Expr::Literal(value, _) = value else {
        return None;
    };
    if !value.data_type().is_integer() {
        return None;
    }
    match value.cast_to(&DataType::Int64) {
        Ok(ScalarValue::Int64(value)) => value,
        _ => None,
    }
}
