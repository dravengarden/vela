//! Which side of a join of `context` with `messages` is kept in memory. Nobody
//! knows how many rows an `unnest` gives, so the engine would keep `context`,
//! which has each message once for every request that sent it.

use super::Signal;
use super::scan::StreamScan;
use datafusion::common::JoinType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult as _, TreeNode as _};
use datafusion::error::Result;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::unnest::UnnestExec;
use std::sync::Arc;

type Plan = Arc<dyn ExecutionPlan>;
type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// These rules with [`KeepMessages`] after the one that chooses the sides.
pub(crate) fn sides(mut rules: Vec<Rule>) -> Vec<Rule> {
    let chosen = rules
        .iter()
        .position(|rule| rule.name() == "join_selection");
    rules.insert(chosen.map_or(0, |at| at + 1), Arc::new(KeepMessages));
    rules
}

#[derive(Debug)]
struct KeepMessages;

impl PhysicalOptimizerRule for KeepMessages {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        plan.transform_up(|plan| {
            let join = plan.downcast_ref::<HashJoinExec>();
            let join = join.filter(|join| {
                // Those of a few requests are kept: then few messages are read.
                matches!(join.join_type(), JoinType::Left | JoinType::Inner)
                    && of_all_requests(join.left())
                    && scan(join.right())
                        .is_some_and(|scan| scan.source.signal() == Signal::Messages)
            });
            match join {
                Some(join) => Ok(Transformed::yes(
                    join.swap_inputs(PartitionMode::Partitioned)?,
                )),
                None => Ok(Transformed::no(plan)),
            }
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "KeepMessages"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether this is `context` without a filter that chooses requests.
fn of_all_requests(plan: &Plan) -> bool {
    scan(plan).is_some_and(|scan| scan.unnested && !scan.chosen)
}

/// The only scan of a plan, and what is above it.
struct Scan<'a> {
    source: &'a StreamScan,
    unnested: bool,
    /// Some filter asks for certain spans, traces or times.
    chosen: bool,
}

fn scan(mut plan: &Plan) -> Option<Scan<'_>> {
    let (mut unnested, mut chosen) = (false, false);
    loop {
        if let Some(source) = plan.downcast_ref::<StreamScan>() {
            return Some(Scan {
                source,
                unnested,
                chosen,
            });
        }
        unnested |= plan.is::<UnnestExec>();
        if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            let columns = collect_columns(filter.predicate());
            let of_request = |name| ["span_id", "trace_id", "ts_ms"].contains(&name);
            chosen |= columns.iter().any(|column| of_request(column.name()));
        }
        let [child] = plan.children()[..] else {
            return None;
        };
        plan = child;
    }
}
