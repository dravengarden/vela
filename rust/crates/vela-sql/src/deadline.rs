//! Stops joins in time. A join can make far more rows than it reads, and only
//! reading gives control back to the runtime. So joins give it back with each
//! batch, and their conditions, which may drop all pairs, look at the clock.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult as _, TreeNode as _};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, NestedLoopJoinExecBuilder, SortMergeJoinExec,
};
use std::sync::Arc;
use std::time::Instant;
use vela_compute::Pacer;

/// When a query must end.
#[derive(Clone)]
pub(crate) struct Deadline {
    pub end: Instant,
    pub pace: Arc<Pacer>,
}
impl Deadline {
    pub(crate) fn passed(&self) -> bool {
        Instant::now() >= self.end || self.pace.expired()
    }
}

pub(crate) struct StopJoins(Arc<ScalarUDF>);

impl std::fmt::Debug for StopJoins {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StopJoins")
    }
}

impl StopJoins {
    pub(crate) fn new(deadline: Deadline) -> Self {
        let check = move |args: &[ColumnarValue]| {
            if deadline.passed() {
                return Err(DataFusionError::Execution(vela_compute::EXHAUSTED.into()));
            }
            Ok(args[0].clone())
        };
        Self(Arc::new(create_udf(
            "in_time",
            vec![DataType::Boolean],
            DataType::Boolean,
            Volatility::Volatile,
            Arc::new(check),
        )))
    }

    fn watch(&self, filter: &JoinFilter, config: &ConfigOptions) -> Result<JoinFilter> {
        let condition = ScalarFunctionExpr::try_new(
            Arc::clone(&self.0),
            vec![Arc::clone(filter.expression())],
            filter.schema(),
            Arc::new(config.clone()),
        )?;
        Ok(JoinFilter::new(
            Arc::new(condition),
            filter.column_indices().to_vec(),
            Arc::clone(filter.schema()),
        ))
    }
}

fn yielding(plan: Arc<dyn ExecutionPlan>) -> Transformed<Arc<dyn ExecutionPlan>> {
    Transformed::yes(Arc::new(CooperativeExec::new(plan)))
}

impl PhysicalOptimizerRule for StopJoins {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>()
                && let Some(filter) = join.filter()
            {
                let filter = self.watch(filter, config)?;
                let join = NestedLoopJoinExecBuilder::from(join).with_filter(Some(filter));
                return Ok(yielding(Arc::new(join.build()?)));
            }
            if let Some(join) = plan.downcast_ref::<HashJoinExec>()
                && let Some(filter) = join.filter()
            {
                let filter = self.watch(filter, config)?;
                return Ok(yielding(
                    join.builder().with_filter(Some(filter)).build_exec()?,
                ));
            }
            if plan.is::<CrossJoinExec>()
                || plan.is::<NestedLoopJoinExec>()
                || plan.is::<HashJoinExec>()
                || plan.is::<SortMergeJoinExec>()
            {
                return Ok(yielding(plan));
            }
            Ok(Transformed::no(plan))
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "StopJoins"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
