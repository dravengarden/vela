//! Conditions on attributes and text columns, checked on a record before its
//! columns are written, which costs far more. They are necessary conditions of
//! the query: what cannot be told here lets a record pass.

use super::columns::Column;
use super::rows::matching;
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use serde_json::Value;
use std::collections::BTreeSet;
use std::io;
use vela_core::LogRecord;
use vela_core::compact;
use vela_fs::compute::{Decoded, Member, Rows};

type Texts = BTreeSet<String>;

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Condition {
    /// There is something at this path of keys, with one of these texts if given.
    Attribute(Vec<String>, Option<Texts>),
    /// The column has one of these texts.
    Text(Column, Texts),
    NoParent,
    All(Vec<Self>),
    Any(Vec<Self>),
}

impl Condition {
    /// What `filter` requires of a record, if it can be told. `scrubbed` tells
    /// that the query sees texts without secrets, unlike the store.
    pub(super) fn of(filter: &Expr, columns: &[Column], scrubbed: bool) -> Option<Self> {
        let of = |expr: &Expr| Self::of(expr, columns, scrubbed);
        let exists = |expr: &Expr| Self::exists(expr, columns);
        // A comparison with NULL is never true.
        let either_exists = |left: &Expr, right: &Expr| exists(left).or_else(|| exists(right));
        match filter {
            Expr::Alias(alias) => of(&alias.expr),
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And => match (of(left), of(right)) {
                    (Some(a), Some(b)) => Some(Self::All(vec![a, b])),
                    (a, b) => a.or(b),
                },
                Operator::Or => Some(Self::Any(vec![of(left)?, of(right)?])),
                Operator::Eq => {
                    let equal = |expr, value| Self::one_of(expr, &[value], columns, scrubbed);
                    let equal = equal(left, &**right).or_else(|| equal(right, &**left));
                    equal.or_else(|| either_exists(left, right))
                }
                Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::RegexMatch
                | Operator::RegexIMatch
                | Operator::RegexNotMatch
                | Operator::RegexNotIMatch => either_exists(left, right),
                _ => None,
            },
            Expr::InList(list) if !list.negated => {
                let values: Vec<_> = list.list.iter().collect();
                Self::one_of(&list.expr, &values, columns, scrubbed)
            }
            Expr::Like(like) => exists(&like.expr),
            Expr::IsNotNull(expr) => exists(expr),
            Expr::IsNull(expr) => {
                (column(expr, columns)? == Column::ParentSpanId).then_some(Self::NoParent)
            }
            Expr::ScalarFunction(call) if call.name() == "json_contains" => {
                Some(Self::Attribute(path(filter, columns)?.1, None))
            }
            _ => None,
        }
    }

    /// `expr` is NULL, or false, unless an attribute is there.
    fn exists(expr: &Expr, columns: &[Column]) -> Option<Self> {
        match expr {
            Expr::Cast(cast) => Self::exists(&cast.expr, columns),
            Expr::TryCast(cast) => Self::exists(&cast.expr, columns),
            Expr::Alias(alias) => Self::exists(&alias.expr, columns),
            _ => {
                let (function, path) = path(expr, columns)?;
                // Others are not NULL without the attribute.
                let strict = ["as_text", "get_str", "get_int", "get_float", "get_bool"];
                let strict = strict.contains(&function.strip_prefix("json_")?);
                strict.then_some(Self::Attribute(path, None))
            }
        }
    }

    fn one_of(expr: &Expr, values: &[&Expr], columns: &[Column], scrubbed: bool) -> Option<Self> {
        let mut texts = Texts::new();
        for value in values {
            let Expr::Literal(value, _) = value else {
                return None;
            };
            // Nothing is equal to NULL.
            let Some(text) = value.try_as_str()? else {
                continue;
            };
            // Text that scrubbing can have made of another. JSON loses keys
            // without a trace.
            let made = text.to_ascii_lowercase().contains("redacted")
                || text.trim_start().starts_with(['{', '[']);
            if scrubbed && made {
                return None;
            }
            texts.insert(text.to_owned());
        }
        let expr = same_text(expr);
        if let Expr::ScalarFunction(call) = expr
            && call.name() == "first_text"
        {
            let one = |arg| Self::one_of(arg, values, columns, scrubbed);
            return Some(Self::Any(call.args.iter().map(one).collect::<Option<_>>()?));
        }
        if let Some(("json_as_text" | "json_get_str", path)) = path(expr, columns) {
            return Some(Self::Attribute(path, Some(texts)));
        }
        let column = column(expr, columns).filter(|column| column.is_plain_text())?;
        Some(Self::Text(column, texts))
    }

    pub(super) fn holds(&self, rec: &LogRecord) -> bool {
        match self {
            Self::Attribute(path, texts) => {
                let value = path.split_first().and_then(|(first, rest)| {
                    let first = rec.attributes.get(first)?;
                    find(first, rest)
                });
                value.is_some_and(|value| is_one_of(value, texts.as_ref()))
            }
            Self::Text(column, texts) => {
                (column.text(rec)).is_some_and(|text| texts.contains(text.as_ref()))
            }
            Self::NoParent => Column::ParentSpanId.text(rec).is_none(),
            Self::All(all) => all.iter().all(|condition| condition.holds(rec)),
            Self::Any(any) => any.iter().any(|condition| condition.holds(rec)),
        }
    }

    /// The members of a record that tell this, but for some that cannot be
    /// told without the whole one.
    pub(super) fn members<'a>(&'a self, all: &mut Vec<Member<'a>>) {
        match self {
            Self::Attribute(path, _) => all.extend(whole(path).map(Member::Attribute)),
            Self::Text(column, _) => all.extend(column.members().into_iter().flatten()),
            Self::NoParent => all.extend(Column::ParentSpanId.members().into_iter().flatten()),
            Self::All(of) | Self::Any(of) => of.iter().for_each(|one| one.members(all)),
        }
    }

    /// The rows for which this [`Self::holds`]. Their members were loaded.
    pub(super) fn select(&self, rows: &Rows<'_>, mut from: Vec<u32>) -> io::Result<Vec<u32>> {
        match self {
            Self::Attribute(path, texts) => {
                let Some(name) = whole(path) else {
                    return Ok(from);
                };
                let Some(cells) = rows.cells(Member::Attribute(name)) else {
                    return Ok(Vec::new());
                };
                cells.retain(&mut from, false, |value| match value {
                    Decoded::Text(text) if path.len() == 1 => {
                        (texts.as_ref()).is_none_or(|texts| texts.contains(&*text))
                    }
                    value => find(&value.json(), &path[1..])
                        .is_some_and(|value| is_one_of(value, texts.as_ref())),
                })?;
                Ok(from)
            }
            Self::Text(..) | Self::NoParent => {
                let mut members = Vec::new();
                self.members(&mut members);
                matching(rows, &members, from, |rec| self.holds(rec))
            }
            Self::All(all) => all
                .iter()
                .try_fold(from, |from, one| one.select(rows, from)),
            Self::Any(any) => {
                let mut held = Vec::new();
                for one in any {
                    let more = one.select(rows, from.clone())?;
                    from.retain(|row| more.binary_search(row).is_err());
                    held.extend(more);
                }
                held.sort_unstable();
                Ok(held)
            }
        }
    }

    /// An attribute and its only possible text, for the index of the store.
    pub(super) fn indexed(&self) -> Option<(&str, &str)> {
        let (key, texts) = match self {
            Self::Attribute(path, Some(texts)) => match path.as_slice() {
                [key] => (key.as_str(), texts),
                _ => return None,
            },
            Self::Text(column, texts) => (column.attribute()?, texts),
            _ => return None,
        };
        // In the index, these can be of something else than the attribute.
        let other = ["legacy.", "resource.", "scope.", "otel.span"];
        let known = !key.is_empty() && !other.iter().any(|other| key.starts_with(other));
        let text = texts.first().filter(|_| texts.len() == 1)?;
        known.then_some((key, text))
    }
}

/// The attribute at the start of a path, unless parts of it are stored apart.
fn whole(path: &[String]) -> Option<&str> {
    let name = path.first()?;
    (name != compact::SPAN).then_some(name)
}

fn find<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(value, |value, key| value.get(key))
}

fn is_one_of(value: &Value, texts: Option<&Texts>) -> bool {
    texts.is_none_or(|texts| match value {
        Value::String(text) => texts.contains(text),
        other => texts.contains(&other.to_string()),
    })
}

/// Casts between kinds of text change nothing.
fn same_text(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => same_text(&alias.expr),
        Expr::Cast(cast)
            if matches!(
                cast.field.data_type(),
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
            ) && matches!(*cast.expr, Expr::Column(_) | Expr::ScalarFunction(_)) =>
        {
            same_text(&cast.expr)
        }
        _ => expr,
    }
}

/// One of the columns of the table.
fn column(expr: &Expr, columns: &[Column]) -> Option<Column> {
    match expr {
        Expr::Column(column) => (columns.iter().copied()).find(|own| own.name() == column.name),
        _ => None,
    }
}

/// The function that reads `attributes`, and the keys that it follows.
fn path<'a>(expr: &'a Expr, columns: &[Column]) -> Option<(&'a str, Vec<String>)> {
    let Expr::ScalarFunction(call) = expr else {
        return None;
    };
    let (json, keys) = call.args.split_first()?;
    let of_attributes = column(json, columns)? == Column::Attributes;
    if !call.name().starts_with("json_") || !of_attributes || keys.is_empty() {
        return None;
    }
    let keys = keys.iter().map(|key| match key {
        Expr::Literal(key, _) => key.try_as_str().flatten().map(str::to_owned),
        _ => None,
    });
    let keys = keys.collect::<Option<Vec<_>>>()?;
    // Scrubbing adds this one to a span.
    (!keys.iter().any(|key| key == "redacted")).then_some((call.name(), keys))
}
