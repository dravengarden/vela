//! Bounds of time that are known only while a query runs, such as
//! `ts_ms >= (SELECT max(ts_ms) - 3600000 FROM logs)` or a join with a window
//! from a CTE. A scan asks for them when it starts to read.
//!
//! Every bound is a necessary condition: the filter or the join still checks
//! each row. A bound that is not known in time, or not understood, is no bound.

mod joins;
#[cfg(test)]
mod tests;

pub(crate) use joins::rules;

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::Schema;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::TreeNode as _;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, IsNullExpr, Literal,
};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use std::sync::Arc;

type Expr = Arc<dyn PhysicalExpr>;

/// The first and last millisecond.
type Range = (i64, i64);
const ALL: Range = (i64::MIN, i64::MAX);
const NOTHING: Range = (i64::MAX, i64::MIN);

fn both(a: Range, b: Range) -> Range {
    (a.0.max(b.0), a.1.min(b.1))
}

/// The smallest range with both.
fn either(a: Range, b: Range) -> Range {
    if a.0 > a.1 {
        b
    } else if b.0 > b.1 {
        a
    } else {
        (a.0.min(b.0), a.1.max(b.1))
    }
}

/// The parts of a millisecond that a time column of a scan counts in. The name in
/// the expression can come from an alias, so only the place says which column it is.
fn unit(column: &Column, schema: &Schema) -> Option<i64> {
    match schema.fields().get(column.index())?.name().as_str() {
        "ts_ms" => Some(1),
        "ts_ns" => Some(1_000_000),
        _ => None,
    }
}

/// Whether [`range`] can learn something from the filter once the query runs.
pub(crate) fn is_late(filter: &Expr, schema: &Schema) -> bool {
    let of_time = |c: &Column| unit(c, schema).is_some();
    collect_columns(filter).iter().any(of_time)
        && filter
            .exists(|e| Ok(e.is::<ScalarSubqueryExpr>() || e.is::<DynamicFilterPhysicalExpr>()))
            .unwrap_or(false)
}

/// The milliseconds that all of the filters allow, as far as it is known now.
pub(crate) fn range(filters: &[Expr], schema: &Schema) -> Range {
    let ranges = filters.iter().map(|filter| allowed(filter, schema));
    ranges.fold(ALL, both)
}

fn allowed(filter: &Expr, schema: &Schema) -> Range {
    if let Some(dynamic) = filter.downcast_ref::<DynamicFilterPhysicalExpr>() {
        return dynamic.current().map_or(ALL, |now| allowed(&now, schema));
    }
    if let Some(value) = filter.downcast_ref::<Literal>() {
        let is_true = matches!(value.value(), ScalarValue::Boolean(Some(true)));
        return if is_true { ALL } else { NOTHING };
    }
    let time = |e: &Expr| unit(e.downcast_ref::<Column>()?, schema);
    if let Some(null) = filter.downcast_ref::<IsNullExpr>() {
        // `ORDER BY ts_ms DESC` would put NULL first, but every record has a time.
        return time(null.arg()).map_or(ALL, |_| NOTHING);
    }
    let Some(binary) = filter.downcast_ref::<BinaryExpr>() else {
        return ALL;
    };
    let (left, op, right) = (binary.left(), *binary.op(), binary.right());
    if op == Operator::And {
        return both(allowed(left, schema), allowed(right, schema));
    }
    if op == Operator::Or {
        return either(allowed(left, schema), allowed(right, schema));
    }
    let (unit, op, value) = if let Some(unit) = time(left) {
        (unit, op, right)
    } else if let (Some(unit), Some(op)) = (time(right), op.swap()) {
        (unit, op, left)
    } else {
        return ALL;
    };
    match (constant(value), op) {
        // Nothing compares with NULL.
        (
            Some(ScalarValue::Int64(None)),
            Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq,
        ) => NOTHING,
        // A strict bound may be in the middle of a millisecond, so it counts as the other kind.
        (Some(ScalarValue::Int64(Some(at))), Operator::Eq) => {
            (at.div_euclid(unit), at.div_euclid(unit))
        }
        (Some(ScalarValue::Int64(Some(at))), Operator::Gt | Operator::GtEq) => {
            (at.div_euclid(unit), i64::MAX)
        }
        (Some(ScalarValue::Int64(Some(at))), Operator::Lt | Operator::LtEq) => {
            (i64::MIN, at.div_euclid(unit))
        }
        _ => ALL,
    }
}

/// The value of an expression without columns, or `None` if it has none yet.
fn constant(value: &Expr) -> Option<ScalarValue> {
    if !collect_columns(value).is_empty() || is_volatile(value) {
        return None;
    }
    let one_row = RecordBatchOptions::new().with_row_count(Some(1));
    let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one_row);
    let cell = value.evaluate(&row.ok()?).ok()?.into_array(1).ok()?;
    ScalarValue::try_from_array(&cell, 0).ok()
}
