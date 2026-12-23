//! The rows of a block that a scan wants, with only the members of the records
//! that it asks for.

use super::{Block, Cells, Definitions, Part, definitions};
use crate::blocks::Blocks;
use crate::col::damaged;
use crate::col::file::{Footer, Reader, RowTest, Selection};
use crate::col::shred::{Column, ColumnId};
use crate::keys::Current;
use std::io;
use vela_compute::Pacer;

/// A member of a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Member<'a> {
    /// The effective time in nanoseconds.
    Time,
    Received,
    Severity,
    SeverityText,
    Body,
    Trace,
    Span,
    Event,
    /// The number of its definition, for [`Rows::definition`].
    Definition,
    /// The members that a compact record leaves out.
    Compact,
    /// See [`Rows::is_span`].
    IsSpan,
    Attribute(&'a str),
    /// A member of the attribute `otel.span`, unless it was left out.
    OfSpan(&'a str),
}

impl Member<'_> {
    /// Where the block has it. `None` if no record of the segment does.
    fn column(self, footer: &Footer) -> Option<ColumnId> {
        let part = match self {
            Self::Time => Part::Time,
            Self::Received => Part::Received,
            Self::Severity => Part::Severity,
            Self::SeverityText => Part::SeverityText,
            Self::Body => Part::Body,
            Self::Trace => Part::Trace,
            Self::Span => Part::Span,
            Self::Event => Part::Event,
            Self::Definition => Part::Definition,
            Self::Compact => Part::Compact,
            Self::IsSpan => Part::HasSpan,
            Self::Attribute(name) => return Some((Part::Attribute, footer.attribute(name)?)),
            Self::OfSpan(name) => return Some((Part::Attribute, footer.of_span(name)?)),
        };
        Some((part, 0))
    }
}

/// Rows of one block. Their columns are read when they are asked for, so few
/// rows cost less than all.
pub struct Rows<'a> {
    footer: &'a Footer,
    number: usize,
    reader: &'a mut Reader,
    definitions: &'a Definitions,
    pace: &'a Pacer,
    block: Block,
    left: Vec<u32>,
    bodies: bool,
    refused: bool,
}

impl<'a> Rows<'a> {
    /// The `current` rows that pass `test`. `None` if some records are not in
    /// columns, or have no certain definition.
    pub(crate) fn of(
        blocks: &'a Blocks,
        number: usize,
        current: &Current,
        reader: &'a mut Reader,
        test: &RowTest,
        pace: &'a Pacer,
    ) -> io::Result<Option<Self>> {
        let footer = &*blocks.columns;
        let (counted, parts) = &footer.blocks[number];
        if !blocks.is_stable()
            || counted.records != parts.rows as u64
            || current.needs_keys() && !current.has_all(blocks, number)
        {
            return Ok(None);
        }
        let Some(definitions) = definitions(footer) else {
            return Ok(None);
        };
        let mut columns = Vec::new();
        let mut rows: Vec<u32> = (0..parts.rows as u32).collect();
        if test.applies(footer, number) {
            let keep = test.rows(reader, footer, number, &mut columns)?;
            rows.retain(|&row| keep[row as usize]);
        }
        let hidden = current.hidden_rows(blocks, number, reader)?;
        if !hidden.is_empty() {
            rows.retain(|row| hidden.binary_search(row).is_err());
        }
        Ok(Some(Self {
            footer,
            number,
            reader,
            definitions,
            pace,
            block: Block {
                columns,
                rows: parts.rows,
                first_ms: counted.min_ts_ms,
            },
            left: rows,
            bodies: false,
            refused: false,
        }))
    }

    /// What is left for the lines to tell, or `None` if they have to tell all.
    pub(crate) fn rest(self) -> Option<Selection> {
        if self.refused {
            return None;
        }
        let mut keep = vec![false; self.block.rows];
        for row in self.left {
            keep[row as usize] = true;
        }
        Some(Selection {
            keep,
            columns: self.block.columns,
        })
    }

    /// The first and the last millisecond of the block.
    #[must_use]
    pub fn bounds(&self) -> (u64, u64) {
        let counted = &self.footer.blocks[self.number].0;
        (counted.min_ts_ms, counted.max_ts_ms)
    }

    /// The numbers of the rows, which rise.
    #[must_use]
    pub fn all(&self) -> &[u32] {
        &self.left
    }

    /// Leaves out all but these rows.
    pub fn keep(&mut self, rows: Vec<u32>) {
        debug_assert!(rows.iter().all(|row| self.left.binary_search(row).is_ok()));
        self.left = rows;
    }

    /// Reads `members` of the rows that are left. `false` if only the lines can
    /// tell what they are.
    pub fn load(&mut self, members: &[Member<'_>]) -> io::Result<bool> {
        if !self.pace.batch(0) {
            return Err(io::Error::other(vela_compute::EXHAUSTED));
        }
        let parts = &self.footer.blocks[self.number].1;
        let mut wanted: Vec<ColumnId> = Vec::new();
        for member in members {
            let Some(id) = member.column(self.footer) else {
                continue;
            };
            match id.0 {
                // Every record has these.
                Part::Time | Part::Received if !parts.has(id) => return Err(damaged()),
                Part::Attribute if !parts.has(id) => wanted.push((Part::Rest, 0)),
                Part::Body => wanted.push((Part::BodyPlace, 0)),
                _ => wanted.push(id),
            }
            if *member == Member::Event {
                wanted.push((Part::Compact, 0));
            }
        }
        wanted.retain(|&id| self.block.column(id).is_none());
        if wanted.iter().any(|&id| parts.has(id)) {
            let few = self.left.len() * 4 < parts.rows;
            let few = few.then_some(self.left.as_slice());
            let known = &mut self.block.columns;
            let wanted = |id| wanted.contains(&id);
            (self.reader).add_columns(self.footer, self.number, wanted, known, few)?;
            if !self.block.valid(self.definitions) {
                self.refused = true;
                return Ok(false);
            }
        }
        if members.contains(&Member::Body) && !self.bodies {
            let known = &mut self.block.columns;
            let free = |_| Ok(());
            (self.reader).add_bodies(self.footer, self.number, &self.left, free, known)?;
            self.bodies = true;
        }
        Ok(true)
    }

    /// A member that is a number, of a row.
    pub fn numbers(&self, member: Member<'_>) -> impl Fn(u32) -> Option<u64> + '_ {
        let part = member.column(self.footer).map_or(Part::Other, |id| id.0);
        let numbers = self.block.numbers(part);
        move |row| numbers(row as usize)
    }

    /// A member that is a text or any value. `None` if no row has one.
    #[must_use]
    pub fn cells(&self, member: Member<'_>) -> Option<Cells<'_>> {
        match member.column(self.footer)? {
            (Part::Attribute, name) => self.block.attribute(name),
            id => self.block.cells(id),
        }
    }

    /// Whether the event name of a row was left out, as it is that of a span.
    pub fn implied_events(&self) -> impl Fn(u32) -> bool + '_ {
        let implied = self.block.implied_events();
        move |row| implied(row as usize)
    }

    /// Whether a row has the attribute `otel.span`, which is an object in every
    /// record that is in columns.
    pub fn is_span(&self) -> impl Fn(u32) -> bool + '_ {
        let bits = match self.block.column((Part::HasSpan, 0)) {
            Some(Column::Bits(bits)) => Some(bits),
            _ => None,
        };
        move |row| bits.is_some_and(|bits| bits[row as usize])
    }

    /// Whether some record has a time of zero, or none and only an effective one.
    #[must_use]
    pub fn has_other_times(&self) -> bool {
        self.footer.blocks[self.number].1.has((Part::Source, 0))
    }

    /// The number of the definition of a row, and the line that defines it.
    pub fn definition(&self) -> impl Fn(u32) -> Option<(u32, &'a str)> + '_ {
        let ids = self.block.numbers(Part::Definition);
        let (footer, definitions) = (self.footer, self.definitions);
        move |row| {
            let number = definitions[&ids(row as usize)?].number;
            Some((number, &*footer.definitions[number as usize]))
        }
    }
}
