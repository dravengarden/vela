//! Lets the filter of a join pass the window and the `unnest` of `steps`. So a
//! join with a few trials reads and sorts these traces instead of all.

use datafusion::common::config::ConfigOptions;
use datafusion::common::internal_err;
use datafusion::common::tree_node::{
    Transformed, TransformedResult as _, TreeNode as _, TreeNodeRecursion,
};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, FilterDescription, FilterPushdownPhase,
};
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, WindowExpr,
};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

type Plan = Arc<dyn ExecutionPlan>;
type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// These rules with [`Through`] in place for the one that pushes down the
/// filters that joins fill in while they run.
pub(crate) fn through(mut rules: Vec<Rule>) -> Vec<Rule> {
    let pushdown = |rule: &Rule| rule.name().starts_with("FilterPushdown");
    if let Some(last) = rules.iter().rposition(pushdown) {
        rules.insert(last + 1, Arc::new(Mark(false)));
        rules.insert(last, Arc::new(Mark(true)));
    }
    rules
}

/// Puts [`Through`] around the operators, or takes it off.
#[derive(Debug)]
struct Mark(bool);

impl PhysicalOptimizerRule for Mark {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        plan.transform_up(|plan| {
            if let Some(through) = plan.downcast_ref::<Through>() {
                return Ok(Transformed::yes(Arc::clone(&through.plan)));
            }
            let columns = if self.0 { unchanged(&plan) } else { None };
            Ok(match columns {
                Some(columns) => Transformed::yes(Arc::new(Through { plan, columns })),
                None => Transformed::no(plan),
            })
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "FiltersThroughSteps"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Columns of the output, and their places in the input, by which rows can be
/// left out before this operator as well as after it.
fn unchanged(plan: &Plan) -> Option<HashMap<usize, usize>> {
    let windows = if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
        window.window_expr()
    } else if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
        window.window_expr()
    } else {
        return plan.downcast_ref::<UnnestExec>().map(unnested);
    };
    // Whole partitions: the others do not change. The input comes first.
    let is_key = |window: &Arc<dyn WindowExpr>, at: usize| {
        let mut keys = window.partition_by().iter();
        keys.any(|key| (key.downcast_ref::<Column>()).is_some_and(|key| key.index() == at))
    };
    let inputs = plan.children().first()?.schema().fields().len();
    let keys = (0..inputs).filter(|&at| windows.iter().all(|window| is_key(window, at)));
    Some(keys.map(|at| (at, at)).collect())
}

fn unnested(plan: &UnnestExec) -> HashMap<usize, usize> {
    let lists = plan.list_column_indices();
    let changed = |at: usize| {
        lists.iter().any(|list| list.index_in_input_schema == at)
            || plan.struct_column_indices().contains(&at)
    };
    let (input, output) = (plan.input().schema(), plan.schema());
    let place = |(at, field): (usize, &Arc<datafusion::arrow::datatypes::Field>)| {
        let mut same = (output.fields().iter().enumerate()).filter(|o| o.1.name() == field.name());
        let (to, _) = same.next()?;
        (same.next().is_none() && !changed(at)).then_some((to, at))
    };
    let fields = input.fields().iter().enumerate();
    fields.filter_map(place).collect()
}

/// An operator that tells which filters may pass. It is only there while the
/// rule runs.
#[derive(Debug)]
struct Through {
    plan: Plan,
    columns: HashMap<usize, usize>,
}

impl DisplayAs for Through {
    fn fmt_as(&self, kind: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.plan.fmt_as(kind, f)
    }
}

impl ExecutionPlan for Through {
    fn name(&self) -> &'static str {
        "Through"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.plan.properties()
    }

    fn children(&self) -> Vec<&Plan> {
        self.plan.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.plan.apply_expressions(f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Plan>,
        options: ReplaceChildrenOptions,
    ) -> Result<Plan> {
        Ok(Arc::new(Self {
            plan: Arc::clone(&self.plan).replace_children(children, options)?,
            columns: self.columns.clone(),
        }))
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
        self.replace_children(children, options)
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        internal_err!("this operator is only there while a plan is made")
    }

    fn gather_filters_for_pushdown(
        &self,
        _: FilterPushdownPhase,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _: &ConfigOptions,
    ) -> Result<FilterDescription> {
        let children = self.plan.children();
        let [child] = children.as_slice() else {
            return Ok(FilterDescription::all_unsupported(&filters, &children));
        };
        let child = ChildFilterDescription::from_child_with_column_mapping(
            &filters,
            self.columns.clone(),
            child,
        )?;
        Ok(FilterDescription::new().with_child(child))
    }
}
