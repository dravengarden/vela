//! The keys of the records of a block, from its columns.

use super::{Block, Decoded};
use crate::blocks::Blocks;
use crate::col::damaged;
use crate::col::file::Reader;
use crate::col::shred::{ColumnId, Part};
use std::io;
use vela_compute::Pacer;
use vela_core::{MAX_VELA_KEY_BYTES, VELA_KEY_ATTR};

/// Shows `visit` each record with a key: its line in the block, the key, and
/// when it was received if that is `wanted`. `None` if only the lines can tell.
pub(crate) fn visit(
    blocks: &Blocks,
    number: usize,
    reader: &mut Reader,
    pace: &Pacer,
    received: bool,
    mut visit: impl FnMut(u32, &str, u64),
) -> io::Result<Option<()>> {
    let footer = &*blocks.columns;
    let (counted, parts) = &footer.blocks[number];
    if counted.records != parts.rows as u64 {
        return Ok(None);
    }
    let Some(name) = footer.attribute(VELA_KEY_ATTR) else {
        return Ok(Some(()));
    };
    let own = (Part::Attribute, name);
    let from = if parts.has(own) { own } else { (Part::Rest, 0) };
    let wanted = |id: ColumnId| id == from || received && id.0 == Part::Received;
    if !pace.batch(parts.stored(wanted)) {
        return Err(io::Error::other(vela_compute::EXHAUSTED));
    }
    let block = Block {
        columns: reader.columns(footer, number, wanted)?,
        rows: parts.rows,
        first_ms: counted.min_ts_ms,
    };
    let Some(cells) = block.attribute(name) else {
        return Ok(Some(()));
    };
    let lines = reader.lines_of_rows(footer, number)?;
    let times = block.numbers(Part::Received);
    for row in 0..parts.rows {
        let Some(Decoded::Text(key)) = cells.get(row)? else {
            continue;
        };
        if key.is_empty() || key.len() > MAX_VELA_KEY_BYTES {
            continue;
        }
        let time = if received {
            times(row).ok_or_else(damaged)?
        } else {
            0
        };
        let line = lines.as_ref().map_or(row as u32, |lines| lines[row]);
        visit(line, &key, time);
    }
    Ok(Some(()))
}

/// The rows of some lines of a block, which rise.
pub(crate) fn rows_of(
    blocks: &Blocks,
    number: usize,
    reader: &mut Reader,
    lines: &[u32],
) -> io::Result<Vec<u32>> {
    if lines.is_empty() {
        return Ok(Vec::new());
    }
    let Some(all) = reader.lines_of_rows(&blocks.columns, number)? else {
        return Ok(lines.to_vec());
    };
    let row = |line| all.binary_search(line).map(|row| row as u32);
    let rows: Result<_, _> = lines.iter().map(row).collect();
    rows.map_err(|_| damaged())
}
