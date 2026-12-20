//! The columns a row filter or an aggregation can observe. A query still
//! decodes complete records for the survivors, including their line numbers.

use super::{
    BTreeMap, BTreeSet, Block, Blocks, Cells, Decoded, Definitions, Footer, IgnoreCase, NO_SERVICE,
    Part, QuerySpec, Reader, SPAN, definitions, io, search, searchable,
};
use crate::AggregateSpec;
use crate::col::file::Selection;
use vela_core::Row;

#[derive(Clone, Copy)]
pub(crate) enum Projection<'a> {
    Aggregate(&'a AggregateSpec),
    Query(&'a QuerySpec),
}

pub(crate) enum Projected {
    Lines,
    Selected(Selection),
    Aggregated,
}

impl Projection<'_> {
    /// Return a mask for a query, or visit the projected rows of an
    /// aggregation in order. Fall back to lines for ambiguous mappings.
    pub(crate) fn read(
        self,
        blocks: &Blocks,
        reader: &mut Reader,
        number: usize,
        mut visit: impl FnMut(Row),
    ) -> io::Result<Projected> {
        let footer = &blocks.columns;
        let (counted, parts) = &footer.blocks[number];
        if !blocks.is_stable() || counted.records != parts.rows as u64 {
            return Ok(Projected::Lines);
        }
        let Some(defs) = definitions(footer) else {
            return Ok(Projected::Lines);
        };
        let mut fields = BTreeSet::new();
        let spec = match self {
            Self::Aggregate(agg) => {
                for dim in &agg.group_by {
                    if !matches!(dim.as_str(), "level" | "service" | "code") {
                        fields.insert(dim.strip_prefix("field:").unwrap_or(dim));
                    }
                }
                fields.extend(agg.metric_field.as_deref());
                &agg.filter
            }
            Self::Query(spec) => spec,
        };
        if let Some(needle) = spec.contains.as_deref() {
            if matches!(self, Self::Aggregate(_)) || needle.is_empty() || !searchable(footer) {
                return Ok(Projected::Lines);
            }
            let columns = reader.columns(footer, number, |(part, name)| match part {
                Part::Attribute => !footer.names[name as usize].span,
                Part::BodyPlace
                | Part::Body
                | Part::SevereBody
                | Part::Span
                | Part::Event
                | Part::Compact
                | Part::Definition
                | Part::Rest => true,
                _ => false,
            })?;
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
        let names: Vec<_> = fields
            .iter()
            .filter_map(|name| footer.attribute(name))
            .collect();
        let rest = names
            .iter()
            .any(|&name| !parts.has((Part::Attribute, name)));
        let columns = reader.columns(footer, number, |(part, name)| match part {
            Part::Time
            | Part::Severity
            | Part::SeverityText
            | Part::Definition
            | Part::Event
            | Part::Compact => true,
            Part::Span => fields.contains("span_id"),
            Part::Trace | Part::ServiceId => spec.filter.is_some(),
            Part::BodyPlace | Part::Body | Part::SevereBody => message,
            Part::Attribute => names.contains(&name),
            Part::Rest => rest,
            _ => false,
        })?;
        let block = Block {
            columns,
            rows: parts.rows,
            first_ms: counted.min_ts_ms,
        };
        if !block.valid(defs) || block.column((Part::Time, 0)).is_none() {
            return Ok(Projected::Lines);
        }
        let mut keep = Vec::new();
        block.project_rows(footer, defs, &fields, |row| match self {
            Self::Aggregate(_) => visit(row),
            Self::Query(_) => keep.push(spec.matches(&row)),
        })?;
        Ok(match self {
            Self::Aggregate(_) => Projected::Aggregated,
            Self::Query(_) => Projected::Selected(Selection {
                keep,
                columns: block.columns,
            }),
        })
    }
}

impl Block {
    fn project_rows(
        &self,
        footer: &Footer,
        defs: &Definitions,
        fields: &BTreeSet<&str>,
        mut visit: impl FnMut(Row),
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
            visit(row);
        }
        Ok(())
    }
}
