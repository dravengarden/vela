//! The columns a row filter or an aggregation can observe. A query still
//! decodes complete records for the survivors, including their line numbers.

use super::Data;
use super::{
    BTreeMap, BTreeSet, Block, Blocks, Cells, Column, ColumnId, Decoded, Definitions, Footer,
    IgnoreCase, NO_SERVICE, Part, QuerySpec, Reader, SPAN, definitions, io, search, searchable,
};
use crate::col::file::Selection;
use crate::keys::Current;
use crate::{AggregateSpec, GroupKey, Observed};
use std::sync::Arc;
use vela_core::Row;

pub(crate) enum Projection<'a, T> {
    Aggregate(&'a AggregateSpec, fn(Observed) -> T),
    Query(&'a QuerySpec),
}

pub(crate) enum Projected {
    Lines,
    Selected(Selection),
    Aggregated,
}

impl<T> Projection<'_, T> {
    /// Return a mask for a query, or visit the projected rows of an
    /// aggregation in order. Fall back to lines for ambiguous mappings. Only
    /// `current` records match.
    pub(crate) fn read(
        &self,
        blocks: &Blocks,
        current: &Current,
        reader: &mut Reader,
        number: usize,
        mut visit: impl FnMut(Option<T>),
    ) -> io::Result<Projected> {
        let footer = &blocks.columns;
        let (counted, parts) = &footer.blocks[number];
        if !blocks.is_stable()
            || counted.records != parts.rows as u64
            || current.needs_keys() && !current.has_all(blocks, number)
        {
            return Ok(Projected::Lines);
        }
        let Some(defs) = definitions(footer) else {
            return Ok(Projected::Lines);
        };
        let hidden = current.hidden_rows(blocks, number, reader)?;
        let mut fields = BTreeSet::new();
        let spec = match *self {
            Self::Aggregate(agg, _) => {
                for dim in &agg.group_by {
                    if !matches!(dim.as_str(), "level" | "service" | "code") {
                        fields.insert(crate::field_key(dim));
                    }
                }
                fields.extend(agg.metric_field.as_deref().map(crate::field_key));
                &agg.filter
            }
            Self::Query(spec) => spec,
        };
        if let Some(needle) = spec.contains.as_deref() {
            if matches!(self, Self::Aggregate(..)) || needle.is_empty() || !searchable(footer) {
                return Ok(Projected::Lines);
            }
            let mut columns = reader.columns(footer, number, |(part, name)| match part {
                Part::Attribute => !footer.names[name as usize].span,
                Part::BodyPlace
                | Part::Span
                | Part::Event
                | Part::Compact
                | Part::Definition
                | Part::Rest => true,
                _ => false,
            })?;
            all_bodies(reader, footer, number, &mut columns)?;
            let block = Block {
                columns,
                rows: parts.rows,
                first_ms: counted.min_ts_ms,
            };
            if !block.valid(defs) {
                return Ok(Projected::Lines);
            }
            let mut rows: Vec<_> = (0..parts.rows as u32).collect();
            search(footer, defs, &block, &IgnoreCase::new(needle), &mut rows)?;
            let mut keep = vec![false; parts.rows];
            for row in rows {
                keep[row as usize] = true;
            }
            hide(&mut keep, &hidden);
            return Ok(Projected::Selected(Selection {
                keep,
                columns: block.columns,
            }));
        }
        fields.extend(spec.field_equals.keys().map(String::as_str));
        let message = spec
            .filter
            .as_ref()
            .is_some_and(|filter| filter.inputs(&mut fields));
        if fields.contains(SPAN)
            || footer.attribute("legacy.code").is_some()
            || footer.attribute("legacy.id").is_some()
        {
            return Ok(Projected::Lines);
        }
        // An attribute with a second source must be resolved on each row.
        let direct = spec.code.is_none()
            && spec.service.is_none()
            && spec.field_equals.is_empty()
            && fields.iter().all(|&name| {
                !matches!(name, "event_name" | "span_id")
                    && defs.values().all(|def| !def.fields.contains_key(name))
            })
            && match self {
                Self::Query(_) => true,
                Self::Aggregate(agg, _) => match agg.group_by.as_slice() {
                    [] => true,
                    [dim] => !matches!(dim.as_str(), "service" | "code" | "level"),
                    _ => false,
                },
            };
        let tests = if direct {
            spec.filter
                .as_ref()
                .map_or_else(|| Some(Vec::new()), vela_core::Filter::field_tests)
        } else {
            None
        };
        let time = tests.is_none()
            || spec.from_ms.is_some()
            || spec.to_ms.is_some()
            || matches!(self, Self::Aggregate(agg, _) if agg.bucket_ms.is_some());
        let names: Vec<_> = fields
            .iter()
            .filter_map(|name| footer.attribute(name))
            .collect();
        let rest = names
            .iter()
            .any(|&name| !parts.has((Part::Attribute, name)));
        let mut columns = reader.columns(footer, number, |(part, name)| match part {
            Part::Time => time,
            Part::Severity | Part::SeverityText => {
                tests.is_none() || spec.min_level.is_some() || matches!(self, Self::Aggregate(..))
            }
            Part::Definition | Part::Event | Part::Compact => tests.is_none(),
            Part::Span => fields.contains("span_id"),
            Part::Trace | Part::ServiceId => tests.is_none() && spec.filter.is_some(),
            Part::BodyPlace => message,
            Part::Attribute => names.contains(&name),
            Part::Rest => rest,
            _ => false,
        })?;
        all_bodies(reader, footer, number, &mut columns)?;
        let block = Block {
            columns,
            rows: parts.rows,
            first_ms: counted.min_ts_ms,
        };
        if !block.valid(defs) || time && block.column((Part::Time, 0)).is_none() {
            return Ok(Projected::Lines);
        }
        let mut keep = Vec::new();
        if let Some(tests) = tests {
            keep = block.test_fields(footer, spec, tests)?;
            hide(&mut keep, &hidden);
            if let Self::Aggregate(agg, wrap) = self {
                block.aggregate_cells(footer, agg, &keep, |seen| visit(seen.map(wrap)))?;
            }
        } else {
            let mut hidden = hidden.iter().copied().peekable();
            block.project_rows(footer, defs, &fields, |at, row| {
                let is_current = hidden.next_if_eq(&at).is_none();
                match self {
                    Self::Aggregate(agg, wrap) => {
                        let seen = agg.observed(&row).filter(|_| is_current);
                        visit(seen.map(wrap));
                    }
                    Self::Query(_) => keep.push(is_current && spec.matches(&row)),
                }
            })?;
        }
        Ok(match self {
            Self::Aggregate(..) => Projected::Aggregated,
            Self::Query(_) => Projected::Selected(Selection {
                keep,
                columns: block.columns,
            }),
        })
    }
}

fn hide(keep: &mut [bool], rows: &[u32]) {
    for &row in rows {
        keep[row as usize] = false;
    }
}

/// Add the bodies of all rows if their places were read. A body column that
/// is missing is damage.
fn all_bodies(
    reader: &mut Reader,
    footer: &Footer,
    number: usize,
    columns: &mut Vec<(ColumnId, Column)>,
) -> io::Result<()> {
    let rows: Vec<_> = (0..footer.blocks[number].1.rows as u32).collect();
    reader.add_bodies(footer, number, &rows, |_| Ok(()), columns)
}

impl Block {
    fn test_fields(
        &self,
        footer: &Footer,
        spec: &QuerySpec,
        tests: Vec<(&str, vela_core::FieldTest<'_>)>,
    ) -> io::Result<Vec<bool>> {
        if tests.is_empty()
            && spec.from_ms.is_none()
            && spec.to_ms.is_none()
            && spec.min_level.is_none()
        {
            return Ok(vec![true; self.rows]);
        }
        let mut rows: Vec<_> = (0..self.rows as u32).collect();
        for (name, test) in tests {
            let Some(cells) = footer.attribute(name).and_then(|id| self.attribute(id)) else {
                return Ok(vec![false; self.rows]);
            };
            cells.retain(&mut rows, false, |value| match value {
                Decoded::Text(text) => test.text(&text),
                Decoded::Int(n) => test.integer(n),
                Decoded::Other(v) => test.json(&v),
            })?;
        }
        let times = self.times();
        let levels = self.levels();
        let mut keep = vec![false; self.rows];
        for row in rows {
            let at = row as usize;
            keep[at] = spec.from_ms.is_none_or(|from| times(at) >= from)
                && spec.to_ms.is_none_or(|to| times(at) <= to)
                && spec.min_level.is_none_or(|min| levels(at) >= min);
        }
        Ok(keep)
    }

    /// Deliver observations in scan order, including the rejected rows.
    /// In particular, numeric samples must never be folded by group here.
    fn aggregate_cells(
        &self,
        footer: &Footer,
        spec: &AggregateSpec,
        keep: &[bool],
        mut visit: impl FnMut(Option<Observed>),
    ) -> io::Result<()> {
        let column = |name: &str| self.attribute(footer.attribute(name)?);
        let dim = spec.group_by.first();
        let group = dim.and_then(|dim| column(crate::field_key(dim)));
        let metric = spec
            .metric_field
            .as_deref()
            .map(crate::field_key)
            .and_then(column);
        let times = self.times();
        let levels = self.levels();
        let bucket = spec.bucket_ms.filter(|&b| b > 0);
        let key = |value: String| -> GroupKey {
            Arc::new(dim.map(|name| (name.clone(), value)).into_iter().collect())
        };
        let missing = key("-".into());
        let mut known = match group.as_ref().map(|c| c.data) {
            Some(Data::Texts(texts)) if texts.codes.is_some() => vec![None; texts.distinct.len()],
            _ => Vec::new(),
        };
        for (at, &matched) in keep.iter().enumerate() {
            if !matched {
                visit(None);
                continue;
            }
            let key = if let Some(cells) = &group
                && let Some(i) = cells.places.get(at)
            {
                if let Data::Texts(texts) = cells.data
                    && !known.is_empty()
                {
                    let slot = &mut known[texts.code(i) as usize];
                    if slot.is_none() {
                        *slot = Some(key(super::text(texts.get(i))?.to_owned()));
                    }
                    Arc::clone(slot.as_ref().unwrap())
                } else {
                    key(match cells.data.get(i)? {
                        Decoded::Text(s) => s.into_owned(),
                        Decoded::Int(n) => n.to_string(),
                        Decoded::Other(v) => v.to_string(),
                    })
                }
            } else {
                Arc::clone(&missing)
            };
            let number = match metric.as_ref().map(|c| c.get(at)).transpose()?.flatten() {
                Some(Decoded::Int(n)) => Some(n.into()),
                Some(Decoded::Other(serde_json::Value::Number(n))) => Some(n),
                _ => None,
            };
            visit(Some(Observed {
                bucket: bucket.map(|b| times(at) / b * b),
                key,
                is_error: levels(at) >= vela_core::Severity::Error,
                number,
            }));
        }
        Ok(())
    }

    fn project_rows(
        &self,
        footer: &Footer,
        defs: &Definitions,
        fields: &BTreeSet<&str>,
        mut visit: impl FnMut(u32, Row),
    ) -> io::Result<()> {
        let attrs: Vec<_> = fields
            .iter()
            .filter_map(|&name| Some((name, self.attribute(footer.attribute(name)?)?)))
            .collect();
        let [event, trace, service, span, body] = [
            Part::Event,
            Part::Trace,
            Part::ServiceId,
            Part::Span,
            Part::Body,
        ]
        .map(|part| self.cells((part, 0)));
        let times = self.times();
        let levels = self.levels();
        let implied = self.implied_events();
        let ids = self.numbers(Part::Definition);
        for at in 0..self.rows {
            let def = ids(at).map(|id| &defs[&id]);
            let string = |cells: &Option<Cells<'_>>| -> io::Result<_> {
                Ok(cells
                    .as_ref()
                    .map(|c| c.get(at))
                    .transpose()?
                    .flatten()
                    .map(|v| v.message().into_owned()))
            };
            let mut row = Row {
                ts_ms: times(at),
                id: None,
                level: levels(at),
                service: def.map_or(NO_SERVICE, |d| &d.service).to_owned(),
                code: if implied(at) {
                    Some(SPAN.into())
                } else {
                    string(&event)?
                },
                trace_id: string(&trace)?,
                vela_service_id: string(&service)?,
                msg: string(&body)?.unwrap_or_default(),
                fields: BTreeMap::new(),
            };
            for &(name, ref cells) in &attrs {
                if let Some(value) = cells.get(at)? {
                    let value = match value {
                        Decoded::Text(s) => s.into_owned().into(),
                        Decoded::Int(n) => n.into(),
                        Decoded::Other(v) => v,
                    };
                    row.fields.insert(name.to_owned(), value);
                }
            }
            if fields.contains("event_name")
                && let Some(code) = &row.code
            {
                row.fields
                    .entry("event_name".into())
                    .or_insert_with(|| code.clone().into());
            }
            if let Some(def) = def {
                for &name in fields {
                    if let Some(value) = def.fields.get(name) {
                        row.fields.insert(name.to_owned(), value.clone());
                    }
                }
            }
            if let Some(id) = string(&span)? {
                row.fields.insert("span_id".into(), id.into());
            }
            visit(at as u32, row);
        }
        Ok(())
    }
}
