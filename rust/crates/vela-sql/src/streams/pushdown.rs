//! What a query asks of a table, as far as the store can use it to read less.
//! Everything here is a necessary condition: `DataFusion` checks the rows again.

use super::columns::{Column, level};
use super::conditions::Condition;
use super::rows::matching;
use super::times::{self, Range};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions as physical;
use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_core::{Filter, LogRecord, QuerySpec, Severity};
use vela_fs::MESSAGES;
use vela_fs::compute::{Member, Rows};

/// The most ids that the index of the blocks can look for.
const MAX_INDEXED_IDS: usize = 64;

type Ids = BTreeSet<String>;

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Pushed {
    pub(super) from_ms: Option<u64>,
    pub(super) to_ms: Option<u64>,
    service: Option<String>,
    min_level: Option<Severity>,
    event_name: Option<String>,
    trace_ids: Option<Ids>,
    conditions: Vec<Condition>,
    /// Of the table.
    columns: &'static [Column],
    force_redact: bool,
    /// No time can match.
    never: bool,
}

impl Pushed {
    pub(super) fn new(
        columns: &'static [Column],
        range: (Option<u64>, Option<u64>),
        force_redact: bool,
    ) -> Self {
        Self {
            columns,
            from_ms: range.0,
            to_ms: range.1,
            force_redact,
            ..Self::default()
        }
    }

    /// Takes a filter of the query. `false` if it is of no use to a scan.
    pub(super) fn add(&mut self, filter: &Expr) -> bool {
        if let Some(ids) = trace_ids(filter) {
            self.add_trace_ids(ids);
            return true;
        }
        if let Some(level) = lowest_level(filter) {
            self.min_level = self.min_level.max(Some(level));
            return true;
        }
        self.add_comparison(filter) || self.add_range(filter) || self.add_condition(filter)
    }

    fn add_range(&mut self, filter: &Expr) -> bool {
        let range = times::range(filter);
        if let Some(range) = range {
            self.narrow(range);
        }
        range.is_some()
    }

    fn add_condition(&mut self, filter: &Expr) -> bool {
        let condition = Condition::of(filter, self.columns, self.force_redact);
        let is_some = condition.is_some();
        self.conditions.extend(condition);
        is_some
    }

    pub(super) fn range(&self) -> Range {
        Range {
            from: self.from_ms.unwrap_or(0),
            to: self.to_ms.unwrap_or(u64::MAX),
        }
    }

    pub(super) fn narrow(&mut self, range: Range) {
        let range = self.range().and(range);
        self.never |= range.is_empty();
        // A bound that excludes nothing is none.
        self.from_ms = Some(range.from).filter(|from| *from > 0 || self.from_ms.is_some());
        self.to_ms = Some(range.to).filter(|to| *to < u64::MAX || self.to_ms.is_some());
    }

    fn add_comparison(&mut self, filter: &Expr) -> bool {
        let Some((column, op, value)) = comparison(filter) else {
            return false;
        };
        if column == "ts_ms" {
            return integer(value).is_some_and(|value| self.add_time(op, value));
        }
        let Some(text) = value.try_as_str().flatten() else {
            return false;
        };
        if op != Operator::Eq || text.is_empty() {
            return false;
        }
        match column {
            // The store has the text from before scrubbing.
            _ if self.force_redact && text.to_ascii_lowercase().contains("redacted") => false,
            "service" => {
                self.service = Some(text.to_owned());
                true
            }
            "event_name" => {
                self.event_name = Some(text.to_owned());
                true
            }
            _ => false,
        }
    }

    pub(super) fn add_trace_ids(&mut self, ids: Ids) {
        self.trace_ids = both(self.trace_ids.take(), Some(ids));
    }

    fn add_time(&mut self, op: Operator, value: i64) -> bool {
        let (from, to) = match op {
            Operator::Eq => (Some(value), Some(value)),
            Operator::GtEq => (Some(value), None),
            Operator::Gt => (Some(value.saturating_add(1)), None),
            Operator::LtEq => (None, Some(value)),
            Operator::Lt => (None, Some(value.saturating_sub(1))),
            _ => return false,
        };
        if let Some(from) = from {
            // Stored times are not negative.
            let from = u64::try_from(from).unwrap_or(0);
            self.from_ms = self.from_ms.max(Some(from));
        }
        if let Some(to) = to {
            if let Ok(to) = u64::try_from(to) {
                self.to_ms = Some(self.to_ms.map_or(to, |old| old.min(to)));
            } else {
                self.never = true;
            }
        }
        true
    }

    /// Whether no record can match.
    pub(super) fn impossible(&self) -> bool {
        self.never
            || self.trace_ids.as_ref().is_some_and(Ids::is_empty)
            || matches!((self.from_ms, self.to_ms), (Some(from), Some(to)) if from > to)
    }

    /// A guess that only compares scans with each other. A scan without filters
    /// counts as large, whatever the store has.
    pub(super) fn estimated_rows(&self) -> usize {
        const ALL: usize = 10_000_000;
        const PER_TRACE: usize = 100;
        let mut rows = ALL;
        for (filtered, part) in [
            (self.from_ms.is_some(), 2),
            (self.to_ms.is_some(), 2),
            (self.min_level.is_some(), 2),
            (self.service.is_some(), 5),
            (self.event_name.is_some(), 5),
            (!self.conditions.is_empty(), 10),
        ] {
            if filtered {
                rows /= part;
            }
        }
        let ids = self.trace_ids.as_ref();
        ids.map_or(rows, |ids| rows.min(ids.len() * PER_TRACE))
    }

    /// The cheap tests of a record, before its columns are written.
    pub(super) fn admits(&self, rec: &LogRecord) -> bool {
        let ts_ms = rec.effective_unix_nano() / 1_000_000;
        self.from_ms.is_none_or(|from| ts_ms >= from)
            && self.to_ms.is_none_or(|to| ts_ms <= to)
            && (self.event_name.as_ref()).is_none_or(|name| rec.event_name.as_deref() == Some(name))
            && (self.trace_ids.as_ref())
                .is_none_or(|ids| rec.trace_id.as_ref().is_some_and(|id| ids.contains(id)))
            && self.conditions.iter().all(|condition| condition.holds(rec))
    }

    /// Leaves out rows that cannot match, as far as it is told without lines.
    /// `false` if only these can tell. The time was checked before.
    pub(super) fn narrow_rows(&self, rows: &mut Rows<'_>) -> io::Result<bool> {
        if let Some(least) = self.min_level {
            let members = [Member::Severity, Member::SeverityText];
            if !rows.load(&members)? {
                return Ok(false);
            }
            let keep = matching(rows, &members, rows.all().to_vec(), |rec| {
                let own = level(rec.severity_number, rec.severity_text.as_deref());
                Severity::parse(own).is_none_or(|own| own >= least)
            })?;
            rows.keep(keep);
        }
        let mut members = Vec::new();
        for condition in &self.conditions {
            condition.members(&mut members);
        }
        if self.event_name.is_some() {
            members.push(Member::Event);
        }
        if self.trace_ids.is_some() {
            members.push(Member::Trace);
        }
        if rows.all().is_empty() || members.is_empty() {
            return Ok(true);
        }
        if !rows.load(&members)? {
            return Ok(false);
        }
        let mut keep = rows.all().to_vec();
        if self.event_name.is_some() {
            keep = matching(rows, &[Member::Event], keep, |rec| {
                rec.event_name == self.event_name
            })?;
        }
        if let Some(ids) = &self.trace_ids {
            keep = matching(rows, &[Member::Trace], keep, |rec| {
                (rec.trace_id.as_ref()).is_some_and(|id| ids.contains(id))
            })?;
        }
        for condition in &self.conditions {
            keep = condition.select(rows, keep)?;
        }
        rows.keep(keep);
        Ok(true)
    }

    /// Whether the ids of a few traces lead to the records.
    pub(super) fn is_narrow(&self) -> bool {
        self.trace_ids.is_some()
    }

    /// What the index of the store can use.
    pub(super) fn spec(&self) -> QuerySpec {
        let quotable = |text: &str| !text.contains(['\'', '\\']);
        let mut filters = Vec::new();
        if let Some(ids) = &self.trace_ids
            && ids.len() <= MAX_INDEXED_IDS
            && ids.iter().all(|id| quotable(id))
        {
            let ids: Vec<_> = ids.iter().map(|id| format!("'{id}'")).collect();
            filters.push(format!("trace_id in ({})", ids.join(", ")));
        }
        // `code` is the event name of a record. In a filter, `event_name` can
        // also be an attribute, which would hide it.
        if let Some(name) = self.event_name.as_ref().filter(|name| quotable(name)) {
            filters.push(format!("code == '{name}'"));
        }
        // Without a filter the scan is slower, and as right.
        let filter = (!filters.is_empty())
            .then(|| Filter::parse(&filters.join(" and ")).ok())
            .flatten();
        QuerySpec {
            from_ms: self.from_ms,
            to_ms: self.to_ms,
            min_level: self.min_level,
            service: self.service.clone(),
            filter,
            field_equals: (self.conditions.iter())
                .filter_map(Condition::indexed)
                .map(|(key, text)| (key.to_owned(), text.to_owned()))
                .collect(),
            ..QuerySpec::default()
        }
    }

    /// The streams that can have the service.
    pub(super) fn select(&self, dirs: &[PathBuf]) -> Vec<PathBuf> {
        let Some(service) = &self.service else {
            return dirs.to_vec();
        };
        let slug = vela_core::sanitize_service_slug(service);
        let wanted = |dir: &&PathBuf| {
            let name = |path: &Path| path.file_name()?.to_str().map(str::to_owned);
            let parent = dir.parent().and_then(name);
            // A stream of its own outside of a store can have any service, and
            // `_other` has those for which there was no room.
            !matches!(parent.as_deref(), Some("logs" | "traces"))
                || name(dir).is_some_and(|name| {
                    let name = name.strip_prefix(MESSAGES).unwrap_or(&name);
                    name == "_other" || name == slug
                })
        };
        dirs.iter().filter(wanted).cloned().collect()
    }
}

impl fmt::Display for Pushed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ids = self.trace_ids.as_ref().map(Ids::len);
        write!(f, "from={:?}, to={:?}", self.from_ms, self.to_ms)?;
        write!(
            f,
            ", service={:?}, level>={:?}",
            self.service, self.min_level
        )?;
        write!(f, ", event_name={:?}, trace_ids={ids:?}", self.event_name)?;
        if !self.conditions.is_empty() {
            write!(f, ", conditions={:?}", self.conditions)?;
        }
        Ok(())
    }
}

/// Ids that satisfy both sides, where `None` is any id.
fn both(a: Option<Ids>, b: Option<Ids>) -> Option<Ids> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.intersection(&b).cloned().collect()),
        (a, b) => a.or(b),
    }
}

fn either(a: Option<Ids>, b: Option<Ids>) -> Option<Ids> {
    let (mut a, mut b) = (a?, b?);
    if a.len() < b.len() {
        std::mem::swap(&mut a, &mut b);
    }
    a.extend(b);
    Some(a)
}

/// The column of an expression. Casts between kinds of text change nothing.
fn column(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(column) => Some(&column.name),
        Expr::Alias(alias) => column(&alias.expr),
        Expr::Cast(cast)
            if matches!(
                cast.field.data_type(),
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
            ) =>
        {
            // The text of a number compares in another way than the number.
            column(&cast.expr).filter(|name| *name != "ts_ms")
        }
        _ => None,
    }
}

fn literal(expr: &Expr) -> Option<&ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value),
        Expr::Alias(alias) => literal(&alias.expr),
        _ => None,
    }
}

fn integer(value: &ScalarValue) -> Option<i64> {
    if !value.data_type().is_integer() {
        return None;
    }
    match value.cast_to(&DataType::Int64) {
        Ok(ScalarValue::Int64(value)) => value,
        _ => None,
    }
}

/// `column op literal`, whichever side the literal is on.
fn comparison(expr: &Expr) -> Option<(&str, Operator, &ScalarValue)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };
    if let (Some(column), Some(value)) = (column(left), literal(right)) {
        return Some((column, *op, value));
    }
    Some((column(right)?, op.swap()?, literal(left)?))
}

/// The trace ids that an expression allows, or `None` if it allows any. The
/// optimizer writes a short `IN` as `OR`.
fn trace_ids(expr: &Expr) -> Option<Ids> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And => both(trace_ids(left), trace_ids(right)),
            Operator::Or => either(trace_ids(left), trace_ids(right)),
            Operator::Eq => {
                let (_, _, value) = comparison(expr).filter(|c| c.0 == "trace_id")?;
                Some(value.try_as_str()?.map(str::to_owned).into_iter().collect())
            }
            _ => None,
        },
        Expr::InList(list) if !list.negated && column(&list.expr) == Some("trace_id") => {
            // Nothing is equal to NULL.
            let ids = list.list.iter().map(|item| literal(item)?.try_as_str());
            let ids: Option<Vec<_>> = ids.collect();
            Some(ids?.into_iter().flatten().map(str::to_owned).collect())
        }
        _ => None,
    }
}

/// The lowest level that an expression allows, or `None` if it allows any.
fn lowest_level(expr: &Expr) -> Option<Severity> {
    let parse = |value: &ScalarValue| Severity::parse(value.try_as_str().flatten()?);
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And => lowest_level(left).max(lowest_level(right)),
            Operator::Or => Some(lowest_level(left)?.min(lowest_level(right)?)),
            Operator::Eq => parse(comparison(expr).filter(|c| c.0 == "level")?.2),
            _ => None,
        },
        Expr::InList(list) if !list.negated && column(&list.expr) == Some("level") => {
            let levels = list.list.iter().map(|item| parse(literal(item)?));
            levels.collect::<Option<Vec<_>>>()?.into_iter().min()
        }
        _ => None,
    }
}

/// As [`trace_ids`], for the filter that a hash join makes of its smaller side.
/// `at` is the place of the column in the scan.
pub(super) fn joined_trace_ids(expr: &Arc<dyn PhysicalExpr>, at: usize) -> Option<Ids> {
    if let Some(dynamic) = expr.downcast_ref::<physical::DynamicFilterPhysicalExpr>() {
        return joined_trace_ids(&dynamic.current().ok()?, at);
    }
    if let Some(binary) = expr.downcast_ref::<physical::BinaryExpr>() {
        let sides = || {
            (
                joined_trace_ids(binary.left(), at),
                joined_trace_ids(binary.right(), at),
            )
        };
        return match binary.op() {
            Operator::And => {
                let (left, right) = sides();
                both(left, right)
            }
            Operator::Or => {
                let (left, right) = sides();
                either(left, right)
            }
            _ => None,
        };
    }
    if let Some(value) = expr.downcast_ref::<physical::Literal>() {
        // The other side has no rows.
        return matches!(value.value(), ScalarValue::Boolean(Some(false))).then(Ids::new);
    }
    let list = expr.downcast_ref::<physical::InListExpr>()?;
    let column = list.expr().downcast_ref::<physical::Column>()?;
    if list.negated() || column.index() != at {
        return None;
    }
    let mut ids = Ids::new();
    for item in list.list() {
        let value = item.downcast_ref::<physical::Literal>()?.value();
        ids.extend(value.try_as_str()?.map(str::to_owned));
    }
    Some(ids)
}
