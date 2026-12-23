//! Aggregates that compare runs. A cluster (a session, a task) is one
//! observation, however many rows it has. Each answer is a JSON object that
//! carries the interval next to what weakens it: unknown values, rows without a
//! cluster, and the share of the largest cluster. Nothing here gives a verdict.

mod calc;
mod dist;

use crate::state::SqlState;
use calc::{Clusters, DEFAULT_LEVEL, Kind, Paths, Runs, no_rows};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Int64Type};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{DataFusionError, Result, exec_err, not_impl_err, plan_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Expr, Signature, Volatility,
};
use datafusion::physical_expr::expressions::Literal;
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

#[allow(clippy::unnecessary_wraps)] // the same shape as the other parts of the engine
pub(crate) fn register(ctx: &SessionContext, state: &Arc<SqlState>) -> anyhow::Result<()> {
    for call in CALLS {
        ctx.register_udaf(AggregateUDF::from(Statistic {
            call,
            signature: Signature::user_defined(Volatility::Immutable),
            state: Arc::clone(state),
        }));
    }
    Ok(())
}

/// What an argument means, and so which types it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arg {
    /// A number, or a condition as 0 and 1.
    Value,
    Number,
    Arm,
    Ended,
    Cluster,
    Step,
    Label,
    /// Optional, a constant.
    Level,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    Compare(Kind),
    Incidence,
    Path,
}

#[derive(Debug)]
struct Call {
    name: &'static str,
    usage: &'static str,
    way: Way,
    args: &'static [(&'static str, Arg)],
}

static CALLS: &[Call] = &[
    Call {
        name: "mean_ci",
        usage: "mean_ci(value, cluster [, level])",
        way: Way::Compare(Kind::Mean),
        args: &[
            ("value", Arg::Value),
            ("cluster", Arg::Cluster),
            ("level", Arg::Level),
        ],
    },
    Call {
        name: "ratio_ci",
        usage: "ratio_ci(num, den, cluster [, level])",
        way: Way::Compare(Kind::Ratio),
        args: &[
            ("num", Arg::Value),
            ("den", Arg::Value),
            ("cluster", Arg::Cluster),
            ("level", Arg::Level),
        ],
    },
    Call {
        name: "diff_ci",
        usage: "diff_ci(value, is_b, cluster [, level])",
        way: Way::Compare(Kind::Diff),
        args: &[
            ("value", Arg::Value),
            ("is_b", Arg::Arm),
            ("cluster", Arg::Cluster),
            ("level", Arg::Level),
        ],
    },
    Call {
        name: "paired_diff_ci",
        usage: "paired_diff_ci(value, is_b, pair [, level])",
        way: Way::Compare(Kind::Paired),
        args: &[
            ("value", Arg::Value),
            ("is_b", Arg::Arm),
            ("pair", Arg::Cluster),
            ("level", Arg::Level),
        ],
    },
    Call {
        name: "cuminc_ci",
        usage: "cuminc_ci(step, ended, at, cluster [, level])",
        way: Way::Incidence,
        args: &[
            ("step", Arg::Number),
            ("ended", Arg::Ended),
            ("at", Arg::Number),
            ("cluster", Arg::Cluster),
            ("level", Arg::Level),
        ],
    },
    Call {
        name: "path_diff",
        usage: "path_diff(is_b, step, label)",
        way: Way::Path,
        args: &[
            ("is_b", Arg::Arm),
            ("step", Arg::Step),
            ("label", Arg::Label),
        ],
    },
];

const ARM: &str = "is_b must be 0 (arm A), 1 (arm B) or NULL, e.g. `variant = 'new'`";
const ENDED: &str =
    "ended must be 1 (this way), 2 (another way), 0 (still running) or NULL, as an integer";

impl Call {
    /// The type that the accumulator gets for an argument of type `given`.
    fn coerce(&self, name: &str, arg: Arg, given: &DataType) -> Result<DataType> {
        let plain = match given {
            DataType::Dictionary(_, value) => value.as_ref(),
            DataType::RunEndEncoded(_, value) => value.data_type(),
            other => other,
        };
        let null = plain.is_null();
        let function = self.name;
        match arg {
            Arg::Value if null || plain.is_numeric() || *plain == DataType::Boolean => {
                Ok(DataType::Float64)
            }
            Arg::Number | Arg::Level if null || plain.is_numeric() => Ok(DataType::Float64),
            Arg::Value | Arg::Number | Arg::Level => plan_err!(
                "{function}: {name} must be a finite number or NULL, not {given}; use TRY_CAST(... AS DOUBLE)"
            ),
            Arg::Arm if null || *plain == DataType::Boolean => Ok(DataType::Boolean),
            Arg::Arm | Arg::Ended | Arg::Step if null || plain.is_integer() => Ok(DataType::Int64),
            Arg::Arm => plan_err!("{function}: {ARM}, not {given}"),
            Arg::Ended => plan_err!("{function}: {ENDED}, not {given}"),
            Arg::Step => plan_err!("{function}: step must be an integer, not {given}"),
            Arg::Cluster if RowConverter::supports_fields(&[SortField::new(given.clone())]) => {
                Ok(given.clone())
            }
            Arg::Label if can_cast_types(given, &DataType::Utf8) => Ok(DataType::Utf8),
            Arg::Cluster | Arg::Label => {
                plan_err!("{function}: {name} must be text or a number, not {given}")
            }
        }
    }

    fn refuse_modifiers(&self, distinct: bool, ordered: bool) -> Result<()> {
        let name = self.name;
        if distinct {
            return not_impl_err!(
                "{name} does not take DISTINCT; use it over a subquery with SELECT DISTINCT"
            );
        }
        if ordered {
            return not_impl_err!(
                "{name} does not depend on the order of rows; leave out ORDER BY"
            );
        }
        Ok(())
    }

    fn level(&self, args: &AccumulatorArgs) -> Result<f64> {
        let name = self.name;
        let place = self.args.iter().position(|(_, arg)| *arg == Arg::Level);
        let Some(expr) = place.and_then(|i| args.exprs.get(i)) else {
            return Ok(DEFAULT_LEVEL);
        };
        let Some(literal) = expr.downcast_ref::<Literal>() else {
            return plan_err!("{name}: level must be a constant, e.g. 0.95");
        };
        match literal.value() {
            ScalarValue::Float64(Some(v)) if *v > 0.0 && *v < 1.0 => Ok(*v),
            _ => plan_err!("{name}: level must be between 0 and 1, e.g. 0.95"),
        }
    }
}

struct Statistic {
    call: &'static Call,
    signature: Signature,
    state: Arc<SqlState>,
}
impl fmt::Debug for Statistic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.call.name)
    }
}
impl PartialEq for Statistic {
    fn eq(&self, other: &Self) -> bool {
        self.call.name == other.call.name && Arc::ptr_eq(&self.state, &other.state)
    }
}
impl Eq for Statistic {}
impl Hash for Statistic {
    fn hash<H: Hasher>(&self, hasher: &mut H) {
        self.call.name.hash(hasher);
    }
}

impl AggregateUDFImpl for Statistic {
    fn name(&self) -> &str {
        self.call.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, given: &[DataType]) -> Result<Vec<DataType>> {
        let args = self.call.args;
        let optional = args.iter().filter(|(_, arg)| *arg == Arg::Level).count();
        if given.len() > args.len() || given.len() < args.len() - optional {
            return plan_err!("wrong number of arguments; use {}", self.call.usage);
        }
        let pairs = args.iter().zip(given);
        pairs
            .map(|((name, arg), given)| self.call.coerce(name, *arg, given))
            .collect()
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let name = format_state_name(args.name, "rows");
        Ok(vec![Field::new(name, DataType::Binary, true).into()])
    }

    /// Changes nothing; it is where the planner shows DISTINCT and ORDER BY.
    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        let call = self.call;
        Some(Box::new(move |function: AggregateFunction, _| {
            let params = &function.params;
            call.refuse_modifiers(params.distinct, !params.order_by.is_empty())?;
            Ok(Expr::AggregateFunction(function))
        }))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        // As a window function, `simplify` was not asked.
        self.call
            .refuse_modifiers(args.is_distinct, !args.order_bys.is_empty())?;
        let tally = match self.call.way {
            Way::Compare(kind) => Tally::Compare(kind, Clusters::default()),
            Way::Incidence => Tally::Incidence(Runs::default()),
            Way::Path => Tally::Path(Paths::default()),
        };
        Ok(Box::new(Group {
            call: self.call,
            level: self.call.level(&args)?,
            tally,
            state: Arc::clone(&self.state),
        }))
    }

    /// Only for a frame whose start moves: rows cannot be taken out again.
    fn create_sliding_accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        not_impl_err!(
            "{} works over a window only from its start (UNBOUNDED PRECEDING); join the rows of each frame and use GROUP BY",
            self.call.name
        )
    }

    /// The answer for an empty window frame or an empty correlated subquery.
    fn default_value(&self, _: &DataType) -> Result<ScalarValue> {
        Ok(ScalarValue::from(match self.call.way {
            Way::Path => "[]".into(),
            _ => no_rows(DEFAULT_LEVEL),
        }))
    }
}

#[derive(Debug)]
enum Tally {
    Compare(Kind, Clusters),
    Incidence(Runs),
    Path(Paths),
}

/// One group of rows.
struct Group {
    call: &'static Call,
    level: f64,
    tally: Tally,
    state: Arc<SqlState>,
}
impl fmt::Debug for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {:?}", self.call.name, self.tally)
    }
}

fn fail(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

impl Group {
    fn numbers(&self, column: &ArrayRef, i: usize) -> Result<Vec<Option<f64>>> {
        let numbers = column.as_primitive::<Float64Type>().iter();
        numbers
            .map(|v| match v {
                Some(v) if !v.is_finite() => exec_err!(
                    "{}: {} must be a finite number or NULL",
                    self.call.name,
                    self.call.args[i].0
                ),
                v => Ok(v),
            })
            .collect()
    }

    fn arms(&self, column: &ArrayRef) -> Result<Vec<Option<usize>>> {
        if let Some(column) = column.as_boolean_opt() {
            return Ok(column.iter().map(|v| v.map(usize::from)).collect());
        }
        let numbers = column.as_primitive::<Int64Type>().iter();
        numbers
            .map(|v| match v {
                None => Ok(None),
                Some(0) => Ok(Some(0)),
                Some(1) => Ok(Some(1)),
                Some(_) => exec_err!("{}: {ARM}", self.call.name),
            })
            .collect()
    }

    /// Memory for the answer, on top of what [`Accumulator::size`] tells.
    fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        let reservation = MemoryConsumer::new(self.call.name).register(&self.state.memory);
        reservation.try_grow(bytes)?;
        Ok(reservation)
    }
}

/// The clusters of a column as bytes; `None` for NULL.
struct Keys {
    rows: datafusion::arrow::row::Rows,
    nulls: Option<datafusion::arrow::buffer::NullBuffer>,
}
impl Keys {
    fn new(column: &ArrayRef) -> Result<Self> {
        let converter = RowConverter::new(vec![SortField::new(column.data_type().clone())])?;
        Ok(Self {
            rows: converter.convert_columns(std::slice::from_ref(column))?,
            // Also the NULLs inside a dictionary or a union.
            nulls: column.logical_nulls(),
        })
    }
    fn get(&self, i: usize) -> Option<&[u8]> {
        let null = self.nulls.as_ref().is_some_and(|nulls| nulls.is_null(i));
        (!null).then(|| self.rows.row(i).data())
    }
}

impl Accumulator for Group {
    fn update_batch(&mut self, columns: &[ArrayRef]) -> Result<()> {
        let rows = columns[0].len();
        match self.call.way {
            Way::Compare(kind) => {
                let y = self.numbers(&columns[0], 0)?;
                let x = match kind {
                    Kind::Ratio => self.numbers(&columns[1], 1)?,
                    _ => vec![Some(0.0); rows],
                };
                let arms = match kind {
                    Kind::Diff | Kind::Paired => self.arms(&columns[1])?,
                    _ => vec![Some(0); rows],
                };
                let keys = Keys::new(&columns[if kind == Kind::Mean { 1 } else { 2 }])?;
                if let Tally::Compare(_, clusters) = &mut self.tally {
                    for i in 0..rows {
                        clusters
                            .add(arms[i], keys.get(i), y[i], x[i])
                            .map_err(fail)?;
                    }
                }
            }
            Way::Incidence => {
                let (steps, at) = (self.numbers(&columns[0], 0)?, self.numbers(&columns[2], 2)?);
                let ended = columns[1].as_primitive::<Int64Type>();
                let keys = Keys::new(&columns[3])?;
                if let Tally::Incidence(runs) = &mut self.tally {
                    for i in 0..rows {
                        let ended = match ended.is_valid(i).then(|| ended.value(i)) {
                            None => None,
                            Some(v @ 0..=2) => Some(v as u8),
                            Some(_) => return exec_err!("cuminc_ci: {ENDED}"),
                        };
                        runs.add(steps[i], ended, at[i], keys.get(i))
                            .map_err(fail)?;
                    }
                }
            }
            Way::Path => {
                let arms = self.arms(&columns[0])?;
                let steps = columns[1].as_primitive::<Int64Type>();
                let labels = columns[2].as_string::<i32>();
                if let Tally::Path(paths) = &mut self.tally {
                    for (i, arm) in arms.into_iter().enumerate() {
                        let Some(arm) = arm else { continue };
                        if steps.is_null(i) {
                            return exec_err!("path_diff: step must be an integer");
                        }
                        let label = labels.is_valid(i).then(|| labels.value(i));
                        paths
                            .add(arm, steps.value(i), label.unwrap_or_default())
                            .map_err(fail)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.state.pace.expired() {
            return exec_err!("{}", vela_compute::EXHAUSTED);
        }
        let scratch = match &mut self.tally {
            Tally::Compare(..) => 0,
            Tally::Incidence(runs) => runs.scratch(),
            Tally::Path(paths) => paths.scratch(),
        };
        let _scratch = self.reserve(scratch)?;
        let answer = match &self.tally {
            Tally::Compare(kind, clusters) => clusters.finish(*kind, self.level),
            Tally::Incidence(runs) => runs
                .finish(self.level, || self.state.pace.expired())
                .ok_or_else(|| fail(vela_compute::EXHAUSTED.into()))?,
            Tally::Path(paths) => paths.finish().map_err(fail)?,
        };
        Ok(ScalarValue::from(answer))
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + match &self.tally {
                Tally::Compare(_, clusters) => clusters.heap(),
                Tally::Incidence(runs) => runs.heap(),
                Tally::Path(paths) => paths.heap(),
            }
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let saved = match &self.tally {
            Tally::Compare(_, clusters) => clusters.save(),
            Tally::Incidence(runs) => runs.save(),
            Tally::Path(paths) => paths.save(),
        };
        Ok(vec![ScalarValue::Binary(Some(saved))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let states: &BinaryArray = states[0].as_binary();
        for saved in states.iter().flatten() {
            match &mut self.tally {
                Tally::Compare(_, clusters) => clusters.merge(saved),
                Tally::Incidence(runs) => runs.merge(saved),
                Tally::Path(paths) => paths.merge(saved),
            }
            .map_err(fail)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
