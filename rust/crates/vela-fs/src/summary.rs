//! What a raw generation contains, gathered line by line for its indexes.

use crate::col::file::{Target, Writer};
use crate::col::index::Index;
use crate::compute::CatalogBuilder;
use crate::{INDEX_VERSION, SegmentMeta};
use std::borrow::Borrow;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use vela_core::{FieldView, Line, LineDecoder, Row, RowView, Severity};

/// Maximum retained exact service-name bytes per segment index before failing open (R17#17).
const MAX_INDEX_SERVICES_BYTES: usize = 64 * 1024;
const MAX_INDEX_SERVICES_COUNT: usize = 256;

/// What all records with one definition have in common.
struct Shared {
    service: Arc<str>,
    service_number: u32,
    fields: Vec<(String, FieldView<'static>)>,
    /// Where the catalog counts `fields`, for each record.
    places: Vec<(usize, usize)>,
    records: u64,
    /// The block that has the text of `fields`.
    block: Option<usize>,
}

/// One record, apart from its fields.
pub(crate) struct Record<'a> {
    pub(crate) ts_ms: u64,
    pub(crate) level: Severity,
    pub(crate) service: &'a str,
    pub(crate) code: Option<&'a str>,
    pub(crate) event: Option<&'a str>,
    pub(crate) trace_id: Option<&'a str>,
    pub(crate) msg: &'a str,
}
impl<'a> Record<'a> {
    pub(crate) fn of(row: &'a Row, event: Option<&'a str>) -> Self {
        Self {
            ts_ms: row.ts_ms,
            level: row.level,
            service: &row.service,
            code: row.code.as_deref(),
            event,
            trace_id: row.trace_id.as_deref(),
            msg: &row.msg,
        }
    }
}
pub(crate) fn fields_of(row: &Row) -> Vec<(&str, FieldView<'_>)> {
    let view = |(name, value)| (String::as_str(name), FieldView::from(value));
    row.fields.iter().map(view).collect()
}

pub(crate) struct SummaryBuilder {
    meta: SegmentMeta,
    services: BTreeSet<String>,
    services_bytes: usize,
    services_overflow: bool,
    level_counts: BTreeMap<Severity, u64>,
    /// Whether there are trace ids, span ids and codes.
    has: [bool; 3],
    decoder: LineDecoder,
    shared: HashMap<u32, Shared>,
    catalog: CatalogBuilder,
    /// Without them, only the metadata is of interest.
    columns: Option<Columns>,
}

struct Columns {
    writer: Writer<Target>,
    index: Index,
    /// Why writing failed.
    error: Option<std::io::Error>,
}

/// A columnar segment that was written in full.
pub(crate) struct Written {
    pub(crate) target: Target,
    pub(crate) len: u64,
    pub(crate) footer_sha256: [u8; 32],
}

impl SummaryBuilder {
    /// Write a columnar segment while reading its lines.
    pub(crate) fn with_columns(raw_bytes: u64, mut writer: Writer<Target>) -> Self {
        let mut builder = Self::new(raw_bytes);
        writer.reserve_block(raw_bytes);
        builder.columns = Some(Columns {
            writer,
            index: Index::default(),
            error: None,
        });
        builder
    }

    /// Why [`Self::line`] failed, if that was not because of the line.
    pub(crate) fn take_error(&mut self) -> Option<std::io::Error> {
        self.columns.as_mut()?.error.take()
    }

    pub(crate) fn new(raw_bytes: u64) -> Self {
        Self {
            meta: SegmentMeta {
                version: INDEX_VERSION,
                min_ts_ms: u64::MAX,
                raw_bytes,
                ..SegmentMeta::untrusted(String::new())
            },
            services: BTreeSet::new(),
            services_bytes: 0,
            services_overflow: false,
            level_counts: BTreeMap::new(),
            has: [false; 3],
            decoder: LineDecoder::default(),
            shared: HashMap::new(),
            catalog: CatalogBuilder::default(),
            columns: None,
        }
    }

    /// Account for a stored line, which is `raw` with its end.
    pub(crate) fn line(&mut self, line: &str, raw: &[u8]) -> Result<(), ()> {
        if !line.trim().is_empty() && !self.plain(line) {
            self.any(line)?;
        }
        let Some(columns) = &mut self.columns else {
            return Ok(());
        };
        columns
            .writer
            .line(raw, &mut columns.index)
            .map(|_| ())
            .map_err(|err| columns.error = Some(err))
    }

    /// A record whose row is cheap to find out. `false` did nothing.
    fn plain(&mut self, line: &str) -> bool {
        let Some(view) = RowView::parse(line) else {
            return false;
        };
        // With room for every field, their order has no influence.
        let room = |fields: usize| self.catalog.has_room(view.fields.len() + fields);
        let shared = match self.shared.entry(view.res) {
            Entry::Occupied(entry) if room(0) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let Some(definition) = self.decoder.definition(view.res) else {
                    return false;
                };
                let fields: Vec<_> = definition
                    .row_fields()
                    .map(|(name, value)| (name, FieldView::from(value).into_owned()))
                    .collect();
                if !room(fields.len()) {
                    return false;
                }
                let service = definition.row_service();
                entry.insert(Shared {
                    service: service.into(),
                    service_number: number(&mut self.columns, service),
                    places: self.catalog.places(&fields),
                    fields,
                    records: 0,
                    block: None,
                })
            }
            Entry::Occupied(_) => return false,
        };
        shared.records += 1;
        if let Some(columns) = &mut self.columns {
            let block = columns.writer.current();
            if shared.block.replace(block) != Some(block) {
                columns.index.fields(&shared.fields);
            }
        }
        let (service, number) = (Arc::clone(&shared.service), shared.service_number);
        let event = view.event_name.as_deref();
        let record = Record {
            ts_ms: view.ts_ms,
            level: view.level,
            service: &service,
            code: event,
            event,
            trace_id: view.trace_id.as_deref(),
            msg: &view.msg,
        };
        self.record(&record, number, &view.fields);
        true
    }

    fn any(&mut self, line: &str) -> Result<(), ()> {
        let decoded = vela_core::classify(line).ok_or(())?;
        let event = match &decoded {
            Line::Record(record) => record.event_name.clone(),
            Line::Definition(id, _) => {
                if let Some(columns) = &mut self.columns {
                    columns.writer.definition(*id, line);
                }
                self.forget(*id);
                None
            }
            _ => None,
        };
        let Some(row) = self.decoder.accept(decoded) else {
            return Ok(());
        };
        if self.decoder.unresolved() > 0 {
            return Err(());
        }
        let number = number(&mut self.columns, &row.service);
        self.record(
            &Record::of(&row, event.as_deref()),
            number,
            &fields_of(&row),
        );
        Ok(())
    }

    /// Settle what the records with a definition shared, before it changes.
    fn forget(&mut self, id: u32) {
        if let Some(shared) = self.shared.remove(&id) {
            self.catalog.repeat(&shared.places, shared.records);
        }
    }

    fn record<K: Borrow<str>>(
        &mut self,
        record: &Record,
        service_number: u32,
        fields: &[(K, FieldView)],
    ) {
        self.catalog.record(record, fields);
        self.meta.min_ts_ms = self.meta.min_ts_ms.min(record.ts_ms);
        self.meta.max_ts_ms = self.meta.max_ts_ms.max(record.ts_ms);
        self.meta.record_count += 1;
        *self.level_counts.entry(record.level).or_insert(0) += 1;
        self.service(record.service);

        let found = [
            record.trace_id.is_some(),
            has_text(fields, "span_id"),
            record.code.is_some() || has_text(fields, "event_name"),
        ];
        for (has, found) in self.has.iter_mut().zip(found) {
            *has |= found;
        }
        if let Some(columns) = &mut self.columns {
            index(&mut columns.index, record, service_number, fields);
        }
    }

    fn service(&mut self, service: &str) {
        if self.services_overflow || self.services.contains(service) {
            return;
        }
        let next_bytes = self.services_bytes.saturating_add(service.len());
        if self.services.len() >= MAX_INDEX_SERVICES_COUNT || next_bytes > MAX_INDEX_SERVICES_BYTES
        {
            self.services_overflow = true;
            self.services.clear();
            self.services_bytes = 0;
        } else {
            self.services_bytes = next_bytes;
            self.services.insert(service.to_owned());
        }
    }

    /// The metadata of the lines, without a segment.
    pub(crate) fn finish(mut self) -> SegmentMeta {
        self.end();
        self.meta.services = self.services.into_iter().collect();
        self.meta
    }

    fn end(&mut self) {
        for id in self.shared.keys().copied().collect::<Vec<_>>() {
            self.forget(id);
        }
        let meta = &mut self.meta;
        if meta.record_count == 0 {
            meta.min_ts_ms = 0;
        }
        meta.level_counts = std::mem::take(&mut self.level_counts)
            .into_iter()
            .map(|(level, count)| (level.as_str().to_owned(), count))
            .collect();
        [meta.has_traces, meta.has_spans, meta.has_codes] = self.has;
    }

    /// End a columnar segment. The index still lacks the payload.
    pub(crate) fn finish_columns(mut self) -> std::io::Result<(SegmentMeta, Written)> {
        self.end();
        let Columns {
            writer, mut index, ..
        } = self
            .columns
            .ok_or_else(|| std::io::Error::other("no columns"))?;
        let mut meta = self.meta;
        // The same services, by the numbers that the counts have.
        let services = index.services();
        if !self.services_overflow {
            meta.services = services;
        }
        let catalog = serde_json::to_vec(&self.catalog.finish())?;
        let (target, len, footer_sha256, counts) = writer.finish(&mut index, &catalog)?;
        if !self.services_overflow {
            meta.counts = counts.into_iter().map(|((s, l), n)| (s, l, n)).collect();
        }
        meta.format = Some(crate::FORMAT.into());
        let written = Written {
            target,
            len,
            footer_sha256,
        };
        Ok((meta, written))
    }
}

/// The number of a service in the index.
fn number(columns: &mut Option<Columns>, service: &str) -> u32 {
    let columns = columns.as_mut();
    columns.map_or(0, |columns| columns.index.service(service))
}

fn has_text<K: Borrow<str>>(fields: &[(K, FieldView)], name: &str) -> bool {
    let mut fields = fields.iter();
    fields.any(|(key, value)| key.borrow() == name && value.as_str().is_some())
}

/// Add a record to the index of its block.
fn index<K: Borrow<str>>(
    index: &mut Index,
    record: &Record,
    service: u32,
    fields: &[(K, FieldView)],
) {
    index.record(record.ts_ms, service, record.level);
    if let Some(id) = record.trace_id {
        index.trace(id);
    }
    if let Some(code) = record.code {
        index.code(code);
    }
    for (name, value) in fields {
        match (name.borrow(), value.as_str()) {
            ("span_id", Some(id)) => index.span(id),
            ("event_name", Some(event)) => index.code(event),
            _ => {}
        }
    }
    index.text(record.msg);
    if let Some(code) = record.code {
        index.text(code);
    }
    index.fields(fields);
}
