//! Pinned, paced read-only snapshot and bounded streaming cursor over raw metrics
//! (`CLB4` + `WAL2`) for SQL virtual tables (`metric_series` and `metrics`).
//!
//! Pins ONE authenticated `CURRENT` manifest + committed `WAL2` prefix for the
//! lifetime of a SQL query, builds a single deterministic `series_id` registry
//! keyed on the full [`vela_core::raw::Series`] identity (including `resource`
//! and `scope`), and streams sample blocks strictly under [`Pacer`] time and
//! memory budgets.

use super::{
    EXHAUSTED, Loss, Manifest, Pin, ROOT, Record, fold, io, read_plan, secure, selector::Filter,
    wal2, writer,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::ControlFlow,
    path::{Path, PathBuf},
    sync::Arc,
};
use vela_compute::{Pacer, metric::SAMPLE_BYTES};
use vela_core::{
    Coverage,
    raw::{Sample, Series},
};

/// Maximum distinct series cataloged into one SQL query snapshot before
/// bounding memory and marking coverage partial.
const MAX_SQL_SERIES: usize = 65_536;

/// Pushdown constraints passed from SQL `xBestIndex` into [`PinnedSnapshot::scan_samples`].
#[derive(Debug, Clone, Default)]
pub struct SqlMetricFilter<'a> {
    pub from_ns: u64,
    pub through_ns: u64,
    pub name: Option<&'a str>,
    pub service: Option<&'a str>,
    pub series_id: Option<i64>,
}

/// Coverage and gap report produced by one [`PinnedSnapshot::scan_samples`] call.
#[derive(Debug, Clone)]
pub struct SqlMetricScanReport {
    pub coverage: Coverage,
    pub reasons: Vec<String>,
    pub out_of_time: bool,
}

/// One authenticated raw-metrics snapshot pinned for the duration of a SQL query.
pub struct PinnedSnapshot {
    root: PathBuf,
    exists: bool,
    manifest: Option<Manifest>,
    wal2_rows: Vec<Record>,
    wal2_losses: Vec<Loss>,
    series_list: Vec<(i64, Arc<Series>)>,
    series_by_json: HashMap<String, i64>,
    series_mem_bytes: usize,
    base_coverage: Coverage,
    base_reasons: Vec<String>,
    sources_tried: Vec<String>,
    _pinned_files: Vec<(std::fs::File, Pin)>,
}

impl PinnedSnapshot {
    /// Open and pin a read-only raw metrics snapshot under `data_dir` bounded by `pace`.
    #[must_use]
    pub fn open(data_dir: &Path, pace: &Pacer) -> Self {
        let root = data_dir.join(ROOT);
        let sources_tried = vec![ROOT.into()];
        match std::fs::metadata(&root) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Self {
                    root,
                    exists: false,
                    manifest: None,
                    wal2_rows: Vec::new(),
                    wal2_losses: Vec::new(),
                    series_list: Vec::new(),
                    series_by_json: HashMap::new(),
                    series_mem_bytes: 0,
                    base_coverage: Coverage::Unavailable,
                    base_reasons: Vec::new(),
                    sources_tried,
                    _pinned_files: Vec::new(),
                };
            }
            Err(err) => {
                return Self {
                    root,
                    exists: true,
                    manifest: None,
                    wal2_rows: Vec::new(),
                    wal2_losses: Vec::new(),
                    series_list: Vec::new(),
                    series_by_json: HashMap::new(),
                    series_mem_bytes: 0,
                    base_coverage: Coverage::Unavailable,
                    base_reasons: vec![format!("cannot access raw metrics: {err}")],
                    sources_tried,
                    _pinned_files: Vec::new(),
                };
            }
            Ok(meta) if !meta.is_dir() => {
                return Self {
                    root,
                    exists: true,
                    manifest: None,
                    wal2_rows: Vec::new(),
                    wal2_losses: Vec::new(),
                    series_list: Vec::new(),
                    series_by_json: HashMap::new(),
                    series_mem_bytes: 0,
                    base_coverage: Coverage::Unavailable,
                    base_reasons: vec!["raw-metrics-v1 is not a directory".into()],
                    sources_tried,
                    _pinned_files: Vec::new(),
                };
            }
            Ok(_) => {}
        }

        let mem_cap = (pace.limits.max_memory_bytes / 2).max(8 << 20);
        let mut last_err_reason = "no valid raw manifest".to_owned();
        let mut loaded: Option<Manifest> = None;
        for _ in 0..3 {
            match Manifest::load(&root) {
                Ok(mut m) => {
                    m.frames.sort_unstable_by_key(|f| f.first);
                    loaded = Some(m);
                    break;
                }
                Err(e) if e.kind() == io::ErrorKind::Unsupported => {
                    last_err_reason = crate::format::UNSUPPORTED.into();
                    break;
                }
                Err(_) => {}
            }
        }
        let Some(m) = loaded else {
            return Self {
                root,
                exists: true,
                manifest: None,
                wal2_rows: Vec::new(),
                wal2_losses: Vec::new(),
                series_list: Vec::new(),
                series_by_json: HashMap::new(),
                series_mem_bytes: 0,
                base_coverage: Coverage::Unavailable,
                base_reasons: vec![last_err_reason],
                sources_tried,
                _pinned_files: Vec::new(),
            };
        };

        let mut base_coverage = Coverage::Complete;
        let mut base_reasons = Vec::new();
        let mut add_gap = |reason: &str| {
            base_coverage = Coverage::Partial;
            if !base_reasons.iter().any(|r| r == reason) {
                base_reasons.push(reason.to_owned());
            }
        };

        // Pin immutable frame descriptors (up to 256) so concurrent compaction cannot
        // unlink blocks referenced by our pinned manifest during the SQL query.
        let mut pinned_files = Vec::new();
        if m.frames.len() <= 256 {
            for f in &m.frames {
                let path = root.join(f.name());
                let pin = Pin::new(&path);
                if let Ok(file) = secure::open_regular_file_read(&path) {
                    pinned_files.push((file, pin));
                }
            }
        }

        // Collect all unique series from CLB4 block footers (no sample decompression).
        let mut all_filter = Filter::new(Vec::new(), None, false);
        all_filter.memory = mem_cap;
        let max_series = (MAX_SQL_SERIES as u64).min((mem_cap / 256).max(1) as u64);
        let mut raw_identities: HashMap<String, Arc<Series>> = HashMap::new();
        let mut series_mem_bytes = 0_usize;
        let series_mem_cap = (mem_cap / 2).max(4 << 20);
        let mut series_truncated = false;

        if let Some(plan) = read_plan::Plan::prepare(
            &root,
            &m.frames,
            0,
            u64::MAX,
            Some(pace),
            Some(&all_filter),
            Some(max_series),
        ) {
            if plan.reads.iter().any(|r| r.broken) {
                add_gap("missing or damaged raw frame");
            }
            if Some(plan.union) != m.retained().map(u128::from) {
                add_gap("missing raw sequences");
            }
            for s in plan.identities.into_values() {
                if let Ok(json) = serde_json::to_string(s.as_ref())
                    && !raw_identities.contains_key(&json)
                {
                    let cost = json.len() + 256;
                    if raw_identities.len() >= MAX_SQL_SERIES
                        || series_mem_bytes.saturating_add(cost) > series_mem_cap
                    {
                        series_truncated = true;
                        break;
                    }
                    series_mem_bytes += cost;
                    raw_identities.insert(json, s);
                }
            }
        } else {
            add_gap(EXHAUSTED);
        }

        // Scan committed WAL2 prefix once under budget.
        let mut wal2_rows = Vec::new();
        let mut wal2_losses = Vec::new();
        if let Some(active) = &m.active_wal {
            let wal_path = root.join(active.name());
            let _wal_pin = Pin::new(&wal_path);
            let wal_mem = (mem_cap / 2).max(4 << 20);
            let wal_limit = (wal_mem as u64 / SAMPLE_BYTES).max(1);
            let mut scan_budget = wal2::ScanBudget::new(Some(pace), Some(wal_limit), Some(wal_mem));
            let scanned = secure::open_regular_file_read(&wal_path).and_then(|file| {
                wal2::scan(
                    &file,
                    active.file,
                    active.header_epoch(&m.epoch),
                    active.base_sequence,
                    Some((0, u64::MAX)),
                    None,
                    None,
                    Some(&mut scan_budget),
                )
            });
            match scanned {
                Ok(scanned) => {
                    if scanned.exhausted {
                        add_gap(EXHAUSTED);
                    }
                    if scanned.saw_torn_tail {
                        add_gap(writer::POWER_LOSS_GAP);
                    }
                    let active_proof = active
                        .epoch
                        .is_none()
                        .then(|| wal2::read_sync_proof(&root, &m.epoch, active.file))
                        .flatten();
                    let manifest_high = active
                        .epoch
                        .is_none()
                        .then(|| m.synced_high.filter(|h| *h >= active.base_sequence))
                        .flatten();
                    let lost_synced = manifest_high.is_some_and(|h| scanned.last_seq < h)
                        || active_proof.is_some_and(|(ph, po)| {
                            (ph >= active.base_sequence && scanned.last_seq < ph)
                                || scanned.valid_end < po
                        });
                    if lost_synced {
                        add_gap(writer::POWER_LOSS_GAP);
                    }
                    for s in scanned.selected_series {
                        if let Ok(json) = serde_json::to_string(s.as_ref())
                            && !raw_identities.contains_key(&json)
                        {
                            let cost = json.len() + 256;
                            if raw_identities.len() >= MAX_SQL_SERIES
                                || series_mem_bytes.saturating_add(cost) > series_mem_cap
                            {
                                series_truncated = true;
                                break;
                            }
                            series_mem_bytes += cost;
                            raw_identities.insert(json, s);
                        }
                    }
                    wal2_losses = scanned.losses;
                    wal2_rows = scanned.rows;
                }
                Err(_) => {
                    add_gap("missing or damaged raw frame");
                }
            }
        }

        if series_truncated {
            add_gap("metric_series catalog exceeded memory limit");
        }

        // Deterministic 1-based series IDs ordered by (service, name, canonical JSON).
        let mut entries: Vec<(String, Arc<Series>)> = raw_identities.into_iter().collect();
        entries.sort_unstable_by(|(ja, sa), (jb, sb)| {
            sa.service
                .cmp(&sb.service)
                .then_with(|| sa.name.cmp(&sb.name))
                .then_with(|| ja.cmp(jb))
        });
        let mut series_list = Vec::with_capacity(entries.len());
        let mut series_by_json = HashMap::with_capacity(entries.len());
        for (idx, (json, s)) in entries.into_iter().enumerate() {
            let sid = i64::try_from(idx + 1).unwrap_or(i64::MAX);
            series_by_json.insert(json, sid);
            series_list.push((sid, s));
        }

        Self {
            root,
            exists: true,
            manifest: Some(m),
            wal2_rows,
            wal2_losses,
            series_list,
            series_by_json,
            series_mem_bytes,
            base_coverage,
            base_reasons,
            sources_tried,
            _pinned_files: pinned_files,
        }
    }

    /// Whether the `raw-metrics-v1` directory exists on disk.
    #[must_use]
    pub const fn exists(&self) -> bool {
        self.exists
    }

    /// Approximate resident bytes held by the pinned series catalog and WAL2 buffer.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.series_mem_bytes + self.wal2_rows.len() * (SAMPLE_BYTES as usize)
    }

    /// All discovered series paired with their deterministic 1-based `series_id`.
    #[must_use]
    pub fn series(&self) -> &[(i64, Arc<Series>)] {
        &self.series_list
    }

    /// Look up one series by its 1-based `series_id`.
    #[must_use]
    pub fn series_by_id(&self, series_id: i64) -> Option<&Arc<Series>> {
        let idx = usize::try_from(series_id.checked_sub(1)?).ok()?;
        self.series_list.get(idx).map(|(_, s)| s)
    }

    /// Base coverage of the pinned snapshot (e.g. for `metric_series` scans).
    #[must_use]
    pub const fn base_coverage(&self) -> Coverage {
        self.base_coverage
    }

    /// Base gap reasons recorded when opening the pinned snapshot.
    #[must_use]
    pub fn base_reasons(&self) -> &[String] {
        &self.base_reasons
    }

    /// Sources attempted when opening this snapshot.
    #[must_use]
    pub fn sources_tried(&self) -> &[String] {
        &self.sources_tried
    }

    /// Resolve a sample's deterministic `series_id` using a frame-scoped cache that
    /// retains strong `Arc<Series>` references so heap-address reuse across dropped
    /// frames can never alias two distinct series.
    fn resolve_series_id(
        &self,
        series: &Arc<Series>,
        ptr_cache: &mut HashMap<usize, (Arc<Series>, Option<i64>)>,
    ) -> Option<i64> {
        let ptr = Arc::as_ptr(series) as usize;
        if let Some((kept, sid)) = ptr_cache.get(&ptr)
            && Arc::ptr_eq(kept, series)
        {
            return *sid;
        }
        let sid = serde_json::to_string(series.as_ref())
            .ok()
            .and_then(|json| self.series_by_json.get(&json).copied());
        ptr_cache.insert(ptr, (Arc::clone(series), sid));
        sid
    }

    /// Stream samples from the pinned manifest + WAL2 matching `spec` strictly under `pace`.
    /// `visit` gets the series ID, the committed sequence and the sample.
    pub fn scan_samples(
        &self,
        spec: &SqlMetricFilter<'_>,
        pace: &Pacer,
        mut visit: impl FnMut(i64, u64, &Sample) -> ControlFlow<()>,
    ) -> SqlMetricScanReport {
        let mut coverage = self.base_coverage;
        let mut reasons = self.base_reasons.clone();
        let mut out_of_time = false;
        let mut add_gap = |reason: &str| {
            if coverage == Coverage::Complete {
                coverage = Coverage::Partial;
            }
            if !reasons.iter().any(|r| r == reason) {
                reasons.push(reason.to_owned());
            }
        };

        let Some(m) = &self.manifest else {
            return SqlMetricScanReport {
                coverage,
                reasons,
                out_of_time,
            };
        };

        let from_ns = spec.from_ns;
        let through_ns = spec.through_ns;
        if from_ns > through_ns {
            return SqlMetricScanReport {
                coverage,
                reasons,
                out_of_time,
            };
        }

        if from_ns < m.cutover_ns {
            add_gap("raw history before cutover unavailable");
        }
        if m.pruned_through.is_some_and(|t| from_ns <= t) {
            add_gap("raw history pruned");
        }
        for l in m.losses.iter().chain(&self.wal2_losses) {
            if l.from_ns <= through_ns && l.through_ns >= from_ns {
                add_gap(&l.cause);
            }
        }

        // Narrow CLB4 footer pushdown using exact `series_id` identity when available.
        let mut push_name = spec.name;
        let mut push_service = spec.service;
        if let Some(target_sid) = spec.series_id {
            let Some(s) = self.series_by_id(target_sid) else {
                return SqlMetricScanReport {
                    coverage,
                    reasons,
                    out_of_time,
                };
            };
            if push_name.is_some_and(|n| n != s.name.as_ref())
                || push_service.is_some_and(|svc| svc != s.service.as_ref())
            {
                return SqlMetricScanReport {
                    coverage,
                    reasons,
                    out_of_time,
                };
            }
            push_name = Some(s.name.as_ref());
            push_service = Some(s.service.as_ref());
        }

        let mut terms: Vec<(&str, &str)> = Vec::new();
        if let Some(name) = push_name {
            terms.push(("__name__", name));
        }
        if let Some(svc) = push_service {
            terms.push(("__service__", svc));
        }
        let mem_cap = (pace.limits.max_memory_bytes / 2).max(8 << 20);
        let mut raw_filter = if terms.is_empty() {
            Filter::new(Vec::new(), None, false)
        } else {
            Filter::new(vec![terms], None, false)
        };
        raw_filter.memory = mem_cap;

        let max_series = (MAX_SQL_SERIES as u64).min((mem_cap / 256).max(1) as u64);
        let Some(mut plan) = read_plan::Plan::prepare(
            &self.root,
            &m.frames,
            from_ns,
            through_ns,
            Some(pace),
            Some(&raw_filter),
            Some(max_series),
        ) else {
            out_of_time = true;
            add_gap(EXHAUSTED);
            return SqlMetricScanReport {
                coverage,
                reasons,
                out_of_time,
            };
        };

        let mut ptr_cache: HashMap<usize, (Arc<Series>, Option<i64>)> = HashMap::new();
        let mut stopped = false;

        'batches: for (lo, hi) in read_plan::batches(&plan.duplicates) {
            let mut seen: BTreeMap<u64, [u8; 32]> = BTreeMap::new();
            let mut conflicts: BTreeSet<u64> = BTreeSet::new();
            for (read, f) in plan.reads.iter_mut().zip(&m.frames) {
                ptr_cache.clear();
                if !read.in_batch(f, lo, hi) {
                    continue;
                }
                if read.broken {
                    add_gap("missing or damaged raw frame");
                    continue;
                }
                if read.bounds.samples == 0 {
                    continue;
                }
                if !pace.batch(read.bounds.frame_bytes as usize) {
                    out_of_time = true;
                    add_gap(EXHAUSTED);
                    break 'batches;
                }
                let Ok(chunks) = read.chunks(f, from_ns, through_ns) else {
                    add_gap("missing or damaged raw frame");
                    continue;
                };
                let mut rows_in_frame = 0_u64;
                for row in chunks.flat_map(read_plan::each) {
                    rows_in_frame += 1;
                    if rows_in_frame.is_multiple_of(256) && !pace.batch(0) {
                        out_of_time = true;
                        add_gap(EXHAUSTED);
                        break 'batches;
                    }
                    let Ok(row) = row else {
                        add_gap("missing or damaged raw frame");
                        break;
                    };
                    let repeated = plan
                        .duplicates
                        .range(..=row.sequence)
                        .next_back()
                        .is_some_and(|(_, end)| row.sequence <= *end);
                    if (repeated && !(lo..=hi).contains(&row.sequence)) || (!repeated && lo > 1) {
                        continue;
                    }
                    if let Some(old) = seen.get(&row.sequence) {
                        if row.fingerprint().is_ok_and(|fp| *old != fp) {
                            conflicts.insert(row.sequence);
                            add_gap("conflicting raw sequence");
                        }
                        continue;
                    }
                    if repeated && let Ok(fp) = row.fingerprint() {
                        seen.insert(row.sequence, fp);
                    }
                    if !(from_ns..=through_ns).contains(&row.sample.event_ns) {
                        continue;
                    }
                    if let Some(name) = push_name
                        && row.sample.series.name.as_ref() != name
                    {
                        continue;
                    }
                    if let Some(svc) = push_service
                        && row.sample.series.service.as_ref() != svc
                    {
                        continue;
                    }
                    let Some(sid) = self.resolve_series_id(&row.sample.series, &mut ptr_cache)
                    else {
                        add_gap("metric_series catalog exceeded memory limit");
                        continue;
                    };
                    if spec.series_id.is_some_and(|want| want != sid) {
                        continue;
                    }
                    if visit(sid, row.sequence, &row.sample).is_break() {
                        stopped = true;
                        break 'batches;
                    }
                }
            }
            let _ = conflicts;
        }

        if !stopped && !out_of_time {
            ptr_cache.clear();
            for (idx, row) in self.wal2_rows.iter().enumerate() {
                if idx.is_multiple_of(256) && !pace.batch(0) {
                    out_of_time = true;
                    add_gap(EXHAUSTED);
                    break;
                }
                if !(from_ns..=through_ns).contains(&row.sample.event_ns) {
                    continue;
                }
                if let Some(name) = push_name
                    && row.sample.series.name.as_ref() != name
                {
                    continue;
                }
                if let Some(svc) = push_service
                    && row.sample.series.service.as_ref() != svc
                {
                    continue;
                }
                let Some(sid) = self.resolve_series_id(&row.sample.series, &mut ptr_cache) else {
                    add_gap("metric_series catalog exceeded memory limit");
                    continue;
                };
                if spec.series_id.is_some_and(|want| want != sid) {
                    continue;
                }
                if visit(sid, row.sequence, &row.sample).is_break() {
                    break;
                }
            }
        }

        let _ = fold::secrets; // keep module imports clean if unused
        SqlMetricScanReport {
            coverage,
            reasons,
            out_of_time,
        }
    }
}
