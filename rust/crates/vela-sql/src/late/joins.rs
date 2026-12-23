//! Bounds of time that one side of a join gives to the other.

use super::Expr;
use datafusion::arrow::array::{AsArray as _, RecordBatch};
use datafusion::arrow::compute::{max, min};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TransformedResult as _, TreeNode as _, TreeNodeRecursion,
};
use datafusion::common::{JoinSide, JoinType};
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::utils::{collect_columns, conjunction, split_conjunction};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation,
};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties as _, PlanProperties,
    SendableRecordBatchStream,
};
use futures::StreamExt as _;
use std::fmt;
use std::sync::Arc;

/// The rules of `DataFusion`, and [`LateBounds`] in its place: just before the
/// filters of joins move down to the scans.
pub(crate) fn rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    let mut rules = PhysicalOptimizer::new().rules;
    let last = rules
        .iter()
        .rposition(|rule| rule.name().starts_with("FilterPushdown"));
    rules.insert(last.unwrap_or(rules.len()), Arc::new(LateBounds));
    rules
}

/// Joins read their left side first. Where a condition bounds a column of the
/// right side by values of the left one, this keeps the smallest and largest
/// of them, and sends them down the right side as a filter.
#[derive(Debug)]
struct LateBounds;

impl PhysicalOptimizerRule for LateBounds {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let found = if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
                (join.join_type(), join.left(), join.right(), join.filter())
            } else if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
                (join.join_type(), join.left(), join.right(), join.filter())
            } else {
                return Ok(Transformed::no(plan));
            };
            let (kind, left, right, filter) = found;
            // Rows of the right side without a partner must not matter.
            let drops = matches!(
                kind,
                JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::RightSemi
            );
            let new = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
            let filter = filter.filter(|_| drops);
            match filter.and_then(|filter| watch(left, right, filter)) {
                Some(sides) => plan.replace_children(sides, new).map(Transformed::yes),
                None => Ok(Transformed::no(plan)),
            }
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "LateBounds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `time op value`, over the columns of the right and the left side.
#[derive(Debug)]
struct Bound {
    time: Expr,
    op: Operator,
    value: Expr,
}

/// Both sides of a join with their part of the work, if there is any.
fn watch(
    left: &Arc<dyn ExecutionPlan>,
    right: &Arc<dyn ExecutionPlan>,
    filter: &JoinFilter,
) -> Option<Vec<Arc<dyn ExecutionPlan>>> {
    // With more partitions, no single one knows all values.
    if left.output_partitioning().partition_count() != 1 {
        return None;
    }
    let parts = split_conjunction(filter.expression());
    let bounds: Vec<_> = parts.into_iter().filter_map(|e| bound(e, filter)).collect();
    if bounds.is_empty() {
        return None;
    }
    let columns = bounds.iter().map(|b| Arc::clone(&b.time)).collect();
    let filter = Arc::new(DynamicFilterPhysicalExpr::new(columns, lit(true)));
    let side = |input: &Arc<dyn ExecutionPlan>, bounds| -> Arc<dyn ExecutionPlan> {
        Arc::new(LateExec {
            input: Arc::clone(input),
            filter: Arc::clone(&filter),
            bounds,
        })
    };
    Some(vec![side(left, Some(bounds.into())), side(right, None)])
}

fn bound(condition: &Expr, filter: &JoinFilter) -> Option<Bound> {
    let binary = condition.downcast_ref::<BinaryExpr>()?;
    let on = |e: &Expr, side: JoinSide| {
        let columns = collect_columns(e);
        let of_side = |c: &Column| filter.column_indices()[c.index()].side == side;
        !columns.is_empty() && columns.iter().all(of_side)
    };
    let is_time = |e: &Expr| e.is::<Column>() && on(e, JoinSide::Right);
    let (left, op, right) = (binary.left(), *binary.op(), binary.right());
    let (time, op, value) = if is_time(left) && on(right, JoinSide::Left) {
        (left, op, right)
    } else if is_time(right) && on(left, JoinSide::Left) {
        (right, op.swap()?, left)
    } else {
        return None;
    };
    let compares = matches!(
        op,
        Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq
    );
    let is_integer = |e: &Expr| e.data_type(filter.schema()).ok() == Some(DataType::Int64);
    if !compares || !is_integer(time) || !is_integer(value) || is_volatile(value) {
        return None;
    }
    // From the columns of the condition to those of the side.
    let of_side = |e: &Expr| {
        Arc::clone(e)
            .transform(|e| {
                let Some(column) = e.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(e));
                };
                let index = filter.column_indices()[column.index()].index;
                let column: Expr = Arc::new(Column::new(column.name(), index));
                Ok(Transformed::yes(column))
            })
            .data()
            .ok()
    };
    Some(Bound {
        time: of_side(time)?,
        op,
        value: of_side(value)?,
    })
}

/// The smallest and largest value of a bound so far.
type Ends = Option<(i64, i64)>;

fn observe(bounds: &[Bound], ends: &mut [Ends], batch: &RecordBatch) -> Option<()> {
    for (bound, ends) in bounds.iter().zip(ends) {
        let values = bound.value.evaluate(batch).ok()?;
        let values = values.into_array(batch.num_rows()).ok()?;
        let values = values.as_primitive_opt::<Int64Type>()?;
        if let (Some(low), Some(high)) = (min(values), max(values)) {
            *ends = Some(ends.map_or((low, high), |(a, b)| (a.min(low), b.max(high))));
        }
    }
    Some(())
}

/// What a row of the right side must satisfy to have any partner.
fn needed(bounds: &[Bound], ends: &[Ends]) -> Expr {
    let mut all = Vec::new();
    for (bound, ends) in bounds.iter().zip(ends) {
        let Some((low, high)) = *ends else {
            // No rows, or only NULL.
            return lit(false);
        };
        let mut add = |op, value: i64| {
            let time = Arc::clone(&bound.time);
            all.push(Arc::new(BinaryExpr::new(time, op, lit(value))) as Expr);
        };
        match bound.op {
            Operator::Gt | Operator::GtEq => add(bound.op, low),
            Operator::Lt | Operator::LtEq => add(bound.op, high),
            _ => {
                add(Operator::GtEq, low);
                add(Operator::LtEq, high);
            }
        }
    }
    conjunction(all)
}

/// Hands on the rows of its input. On the left side of a join it fills the
/// filter; on the right side it sends the filter down and is gone after that.
#[derive(Clone, Debug)]
struct LateExec {
    input: Arc<dyn ExecutionPlan>,
    filter: Arc<DynamicFilterPhysicalExpr>,
    /// On the left side only.
    bounds: Option<Arc<[Bound]>>,
}

impl DisplayAs for LateExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LateExec: {}", self.filter)
    }
}

impl ExecutionPlan for LateExec {
    fn name(&self) -> &'static str {
        "LateExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Expr) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        f(&(Arc::clone(&self.filter) as Expr))
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.swap_remove(0),
            ..Self::clone(&self)
        }))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let new = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
        self.replace_children(children, new)
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parents: Vec<Expr>,
        _: &ConfigOptions,
    ) -> Result<FilterDescription> {
        let mut child = ChildFilterDescription::from_child(&parents, &self.input)?;
        if phase == FilterPushdownPhase::Post && self.bounds.is_none() {
            child = child.with_self_filter(Arc::clone(&self.filter) as Expr);
        }
        Ok(FilterDescription::new().with_child(child))
    }

    fn handle_child_pushdown_result(
        &self,
        _: FilterPushdownPhase,
        result: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let answer = FilterPushdownPropagation::if_all(result);
        Ok(if self.bounds.is_none() {
            answer.with_updated_node(Arc::clone(&self.input))
        } else {
            answer
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let Some(bounds) = self.bounds.clone() else {
            return Ok(input);
        };
        // A recursive query runs its joins again, with other rows.
        self.filter.reset();
        let filter = Arc::clone(&self.filter);
        let mut ends = Some(vec![None; bounds.len()]);
        let batches = input.map(Some).chain(futures::stream::iter([None]));
        let batches = batches.filter_map(move |batch| {
            match (&batch, &mut ends) {
                (Some(Ok(batch)), Some(so_far)) => {
                    if observe(&bounds, so_far, batch).is_none() {
                        ends = None;
                    }
                }
                (Some(Err(_)), _) => ends = None,
                // The join reads the right side only after this.
                (None, Some(ends)) => drop(filter.update(needed(&bounds, ends))),
                _ => {}
            }
            std::future::ready(batch)
        });
        let schema = self.schema();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
    }
}
