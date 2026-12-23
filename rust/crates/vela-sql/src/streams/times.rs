//! Which times satisfy a comparison, for all the ways to write one. The answer
//! may be a little too wide, as every row is checked again.

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};

const NS_PER_MS: f64 = 1e6;

/// Milliseconds, both inclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Range {
    pub(super) from: u64,
    pub(super) to: u64,
}

impl Range {
    pub(super) const ALL: Self = Self {
        from: 0,
        to: u64::MAX,
    };
    pub(super) const NONE: Self = Self {
        from: u64::MAX,
        to: 0,
    };

    pub(super) fn is_empty(self) -> bool {
        self.from > self.to
    }

    pub(super) fn and(self, other: Self) -> Self {
        Self {
            from: self.from.max(other.from),
            to: self.to.min(other.to),
        }
    }

    /// The first and last millisecond, which may be those of an `i64`.
    pub(super) fn between((from, to): (i64, i64)) -> Self {
        let Ok(last) = u64::try_from(to) else {
            return Self::NONE;
        };
        Self {
            from: u64::try_from(from).unwrap_or(0),
            to: if to == i64::MAX { u64::MAX } else { last },
        }
    }

    /// `time op bound`, where the time is known up to `slack`.
    fn of(op: Operator, bound: f64, slack: f64) -> Option<Self> {
        // Casts of negative numbers and of those that are too large saturate.
        let from = ((bound - slack) / NS_PER_MS).floor() as u64;
        let to = (bound + slack) / NS_PER_MS;
        let range = Self {
            from,
            to: to.ceil() as u64,
        };
        Some(match op {
            _ if bound.is_nan() => return None,
            Operator::Eq | Operator::Lt | Operator::LtEq if to < 0. => Self::NONE,
            Operator::Eq => range,
            Operator::Gt | Operator::GtEq => Self { from, ..Self::ALL },
            Operator::Lt | Operator::LtEq => Self {
                to: range.to,
                ..Self::ALL
            },
            _ => return None,
        })
    }
}

/// An expression of the time of a record that grows with it.
#[derive(Clone, Copy)]
struct Time {
    /// Nanoseconds for each one of its value, where the value of a timestamp
    /// is in nanoseconds.
    unit: f64,
    /// How far rounding can have moved it.
    slack: f64,
}

fn unit(unit: TimeUnit) -> f64 {
    match unit {
        TimeUnit::Second => 1e9,
        TimeUnit::Millisecond => 1e6,
        TimeUnit::Microsecond => 1e3,
        TimeUnit::Nanosecond => 1.,
    }
}

/// `None` for another time zone, which a cast would shift by.
fn timestamp(kind: &DataType) -> Option<f64> {
    match kind {
        DataType::Timestamp(of, zone)
            if zone
                .as_deref()
                .is_none_or(|zone| ["UTC", "+00:00", "Z"].contains(&zone)) =>
        {
            Some(unit(*of))
        }
        _ => None,
    }
}

impl Time {
    fn rounded(self, unit: f64) -> Self {
        Self {
            slack: self.slack + unit,
            ..self
        }
    }

    /// Its number as a timestamp in this unit.
    fn stamp(self, unit: f64) -> Self {
        Self {
            unit: self.unit / unit,
            ..self
        }
        .rounded(self.unit)
    }

    /// Whether its value is a timestamp comes with it.
    fn of(expr: &Expr) -> Option<(Self, bool)> {
        // A finer value of a time of now can be too large for its type, which
        // is an error or another time.
        Self::parse(expr).filter(|(time, _)| time.unit >= 0.999)
    }

    fn parse(expr: &Expr) -> Option<(Self, bool)> {
        Some(match expr {
            Expr::Column(column) => {
                let unit = match column.name.as_str() {
                    "ts_ms" => NS_PER_MS,
                    "ts_ns" => 1.,
                    _ => return None,
                };
                // Also covers the precision of a float.
                let slack = NS_PER_MS;
                (Self { unit, slack }, false)
            }
            Expr::Alias(alias) => Self::of(&alias.expr)?,
            Expr::Cast(cast) => Self::cast(&cast.expr, cast.field.data_type())?,
            Expr::TryCast(cast) => Self::cast(&cast.expr, cast.field.data_type())?,
            Expr::ScalarFunction(call) => {
                let [arg] = call.args.as_slice() else {
                    return None;
                };
                let (time, is_stamp) = Self::of(arg)?;
                let of = match call.name() {
                    "to_timestamp" | "to_timestamp_seconds" => 1e9,
                    "to_timestamp_millis" => 1e6,
                    "to_timestamp_micros" => 1e3,
                    "to_timestamp_nanos" => 1.,
                    _ => return None,
                };
                if is_stamp {
                    (time.rounded(of * time.unit), true)
                } else {
                    (time.stamp(of), true)
                }
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let (time, false) = Self::of(left)? else {
                    return None;
                };
                let by = number(literal(right)?).filter(|by| *by > 0.)?;
                let unit = match op {
                    Operator::Divide => time.unit * by,
                    Operator::Multiply => time.unit / by,
                    _ => return None,
                };
                (Self { unit, ..time }.rounded(unit), false)
            }
            _ => return None,
        })
    }

    fn cast(expr: &Expr, to: &DataType) -> Option<(Self, bool)> {
        let (time, is_stamp) = Self::of(expr)?;
        if let Some(unit) = timestamp(to) {
            let time = if is_stamp {
                time.rounded(unit * time.unit)
            } else {
                time.stamp(unit)
            };
            return Some((time, true));
        }
        // Rounds to a whole number at worst.
        let wide = matches!(
            to,
            DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Decimal128(..)
        );
        (wide && !is_stamp).then(|| (time.rounded(time.unit), false))
    }
}

fn literal(expr: &Expr) -> Option<&ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value),
        Expr::Alias(alias) => literal(&alias.expr),
        _ => None,
    }
}

fn number(value: &ScalarValue) -> Option<f64> {
    let kind = value.data_type();
    if !kind.is_numeric() {
        return None;
    }
    match value.cast_to(&DataType::Float64) {
        Ok(ScalarValue::Float64(value)) => value,
        _ => None,
    }
}

fn nanoseconds(value: &ScalarValue) -> Option<f64> {
    let unit = timestamp(&value.data_type())?;
    match value.cast_to(&DataType::Int64) {
        Ok(ScalarValue::Int64(Some(value))) => Some(value as f64 * unit),
        _ => None,
    }
}

/// The times of a comparison of the time with a constant.
pub(super) fn range(expr: &Expr) -> Option<Range> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };
    let (time, op, value) = match (Time::of(left), Time::of(right)) {
        (Some(time), None) => (time, *op, literal(right)?),
        (None, Some(time)) => (time, op.swap()?, literal(left)?),
        _ => return None,
    };
    let (Time { unit, slack }, is_stamp) = time;
    let value = if is_stamp {
        nanoseconds(value)
    } else {
        number(value)
    };
    Range::of(op, value? * unit, slack)
}
