//! The calculation behind the aggregates, without the engine: what is kept for
//! each group, how two parts of a group join, and the answer as JSON.
//!
//! The order of rows never shows: sums inside a cluster are exact, clusters are
//! taken by key, and runs and steps are sorted.

use super::dist::{normal_quantile, t_quantile};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// Most steps of one path that [`Paths`] aligns after the equal start and end.
const MAX_ALIGNED_STEPS: usize = 2_048;
/// Most steps of one path.
const MAX_PATH_STEPS: usize = 65_536;
pub(super) const DEFAULT_LEVEL: f64 = 0.95;

/// The bytes of a cluster. Equal bytes are the same cluster.
type Key = Box<[u8]>;

/// What the allocator adds to a small block.
const BLOCK: usize = 16;

/// The nodes of a map, about: a node has room for 11 entries and is at least half full.
fn nodes<V>(map: &BTreeMap<Key, V>) -> usize {
    map.len().div_ceil(6) * (11 * size_of::<(Key, V)>() + 2 * BLOCK)
}

/// The answer of a group without rows.
pub(super) fn no_rows(level: f64) -> String {
    Value::from(Interval::none(level, "no rows").json()).to_string()
}

/// A sum without rounding (Shewchuk): parts that do not overlap, small to large.
#[derive(Debug, Clone, Default)]
struct Sum(Vec<f64>);
impl Sum {
    fn add(&mut self, mut x: f64) -> Result<(), String> {
        let mut kept = 0;
        for i in 0..self.0.len() {
            let y = self.0[i];
            let (large, small) = if x.abs() < y.abs() { (y, x) } else { (x, y) };
            x = large + small;
            let rest = small - (x - large);
            if rest != 0.0 {
                self.0[kept] = rest;
                kept += 1;
            }
        }
        self.0.truncate(kept);
        if !x.is_finite() {
            return Err("the values are too large to add".into());
        }
        if x != 0.0 {
            self.0.push(x);
        }
        Ok(())
    }

    /// The float next to the exact sum.
    fn value(&self) -> f64 {
        let mut parts = self.0.iter().rev().copied();
        let (mut sum, mut rest) = (parts.next().unwrap_or(0.0), 0.0);
        for part in parts.by_ref() {
            let before = sum;
            sum = before + part;
            rest = part - (sum - before);
            if rest != 0.0 {
                break;
            }
        }
        // Half way between two floats, the next part decides.
        if parts.next().is_some_and(|next| next * rest.signum() > 0.0) && rest != 0.0 {
            let up = sum + rest * 2.0;
            if (up - sum).total_cmp(&(rest * 2.0)).is_eq() {
                sum = up;
            }
        }
        sum
    }

    fn heap(&self) -> usize {
        self.0.capacity() * size_of::<f64>()
    }
}

/// Reads what the `save` functions wrote.
struct Saved<'a>(&'a [u8]);
impl<'a> Saved<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8], String> {
        let (now, rest) = self.0.split_at_checked(n).ok_or("a damaged state")?;
        self.0 = rest;
        Ok(now)
    }
    fn u64(&mut self) -> Result<u64, String> {
        let bytes = self.bytes(8)?.try_into().map_err(|_| "a damaged state")?;
        Ok(u64::from_le_bytes(bytes))
    }
    fn f64(&mut self) -> Result<f64, String> {
        self.u64().map(f64::from_bits)
    }
    fn text(&mut self) -> Result<&'a [u8], String> {
        let n = self.u64()?;
        self.bytes(n as usize)
    }
}

fn save_text(out: &mut Vec<u8>, text: &[u8]) {
    out.extend((text.len() as u64).to_le_bytes());
    out.extend(text);
}

/// The rows of one cluster in one arm.
#[derive(Debug, Clone, Default)]
struct Part {
    y: Sum,
    x: Sum,
    n: u64,
}
impl Part {
    fn mean(&self) -> f64 {
        self.y.value() / self.n as f64
    }
    fn heap(&self) -> usize {
        self.y.heap() + self.x.heap()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Kind {
    Mean,
    Ratio,
    Diff,
    Paired,
}

#[derive(Debug, Default)]
pub(super) struct Clusters {
    // Boxed: with many groups, most maps have few entries and nodes have room for 11.
    parts: BTreeMap<Key, Box<[Part; 2]>>,
    unknown: [u64; 2],
    skipped: u64,
    heap: usize,
}

impl Clusters {
    /// One row. `x` counts only for [`Kind::Ratio`].
    pub(super) fn add(
        &mut self,
        arm: Option<usize>,
        key: Option<&[u8]>,
        y: Option<f64>,
        x: Option<f64>,
    ) -> Result<(), String> {
        let (Some(arm), Some(key)) = (arm, key) else {
            self.skipped += 1;
            return Ok(());
        };
        let (Some(y), Some(x)) = (y, x) else {
            self.unknown[arm] += 1;
            return Ok(());
        };
        self.join(key, arm, &[y], &[x], 1)
    }

    fn join(&mut self, key: &[u8], arm: usize, y: &[f64], x: &[f64], n: u64) -> Result<(), String> {
        if !self.parts.contains_key(key) {
            self.parts.insert(key.into(), Box::default());
            self.heap += key.len() + size_of::<[Part; 2]>() + 2 * BLOCK;
        }
        let Some(parts) = self.parts.get_mut(key) else {
            return Ok(());
        };
        let part = &mut parts[arm];
        let before = part.heap();
        for y in y {
            part.y.add(*y)?;
        }
        for x in x {
            part.x.add(*x)?;
        }
        part.n += n;
        self.heap += part.heap() - before;
        Ok(())
    }

    pub(super) fn heap(&self) -> usize {
        self.heap + nodes(&self.parts)
    }

    pub(super) fn save(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for count in [self.unknown[0], self.unknown[1], self.skipped] {
            out.extend(count.to_le_bytes());
        }
        for (key, parts) in &self.parts {
            save_text(&mut out, key);
            for part in parts.iter() {
                out.extend(part.n.to_le_bytes());
                for sum in [&part.y, &part.x] {
                    out.extend((sum.0.len() as u64).to_le_bytes());
                    out.extend(sum.0.iter().flat_map(|v| v.to_le_bytes()));
                }
            }
        }
        out
    }

    pub(super) fn merge(&mut self, saved: &[u8]) -> Result<(), String> {
        let mut saved = Saved(saved);
        for count in &mut self.unknown {
            *count += saved.u64()?;
        }
        self.skipped += saved.u64()?;
        while !saved.0.is_empty() {
            let key = saved.text()?;
            for arm in 0..2 {
                let n = saved.u64()?;
                let mut sum = || -> Result<Vec<f64>, String> {
                    let len = saved.u64()?;
                    (0..len).map(|_| saved.f64()).collect()
                };
                let (y, x) = (sum()?, sum()?);
                self.join(key, arm, &y, &x, n)?;
            }
        }
        Ok(())
    }

    pub(super) fn finish(&self, kind: Kind, level: f64) -> String {
        if self.parts.is_empty() && self.unknown == [0; 2] && self.skipped == 0 {
            return no_rows(level);
        }
        let both = || self.parts.values().filter(|p| p[0].n > 0 && p[1].n > 0);
        match kind {
            Kind::Mean => with_counts(&mean_interval(&arm_means(self, 0), level), self),
            Kind::Ratio => with_counts(&ratio_interval(self, level), self),
            Kind::Diff => {
                let (a, b) = (arm_means(self, 0), arm_means(self, 1));
                let mut out = welch_interval(&a, &b, level).json();
                out.insert("clusters_in_both".into(), both().count().into());
                with_arms(out, self)
            }
            Kind::Paired => {
                let diffs: Vec<f64> = both().map(|p| p[1].mean() - p[0].mean()).collect();
                let mut out = mean_interval(&diffs, level).json();
                out.insert("pairs".into(), diffs.len().into());
                out.insert("unpaired".into(), (self.parts.len() - diffs.len()).into());
                with_arms(out, self)
            }
        }
        .to_string()
    }
}

#[derive(Debug)]
struct Interval {
    estimate: Option<f64>,
    bounds: Option<(f64, f64)>,
    se: Option<f64>,
    df: Option<f64>,
    level: f64,
    note: Option<&'static str>,
}

impl Interval {
    fn none(level: f64, note: &'static str) -> Self {
        Self {
            estimate: None,
            bounds: None,
            se: None,
            df: None,
            level,
            note: Some(note),
        }
    }

    /// A t interval. Without variation there is an estimate and no interval:
    /// five equal results do not show that the sixth is equal too.
    fn t(estimate: f64, se: f64, df: f64, level: f64) -> Self {
        let flat = se <= 10.0 * f64::EPSILON * estimate.abs();
        let half = t_quantile(f64::midpoint(1.0, level), df) * se;
        Self {
            estimate: Some(estimate),
            bounds: (!flat).then_some((estimate - half, estimate + half)),
            se: Some(se),
            df: Some(df),
            level,
            note: flat.then_some("no variation between clusters, so no interval"),
        }
    }

    fn json(&self) -> Map<String, Value> {
        let mut out = Map::new();
        out.insert("estimate".into(), json!(self.estimate));
        out.insert("lo".into(), json!(self.bounds.map(|b| b.0)));
        out.insert("hi".into(), json!(self.bounds.map(|b| b.1)));
        out.insert("se".into(), json!(self.se));
        if let Some(df) = self.df {
            out.insert("df".into(), json!(df));
        }
        out.insert("level".into(), json!(self.level));
        if let Some(note) = self.note {
            out.insert("note".into(), note.into());
        }
        out
    }
}

fn arm_means(acc: &Clusters, arm: usize) -> Vec<f64> {
    let parts = acc.parts.values().map(|p| &p[arm]);
    parts.filter(|p| p.n > 0).map(Part::mean).collect()
}

fn mean_and_variance(values: &[f64]) -> (f64, f64) {
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    let squares: f64 = values.iter().map(|v| (v - mean) * (v - mean)).sum();
    (mean, squares / (n - 1.0))
}

const ONE_CLUSTER: &str = "fewer than two clusters, so no interval";

fn point(estimate: f64, level: f64) -> Interval {
    Interval {
        estimate: Some(estimate),
        ..Interval::none(level, ONE_CLUSTER)
    }
}

fn mean_interval(values: &[f64], level: f64) -> Interval {
    match values {
        [] => Interval::none(level, "no known values"),
        [one] => point(*one, level),
        _ => {
            let n = values.len() as f64;
            let (mean, variance) = mean_and_variance(values);
            Interval::t(mean, (variance / n).sqrt(), n - 1.0, level)
        }
    }
}

fn welch_interval(a: &[f64], b: &[f64], level: f64) -> Interval {
    if a.is_empty() || b.is_empty() {
        return Interval::none(level, "an arm has no known values");
    }
    let ((mean_a, var_a), (mean_b, var_b)) = (mean_and_variance(a), mean_and_variance(b));
    let diff = mean_b - mean_a;
    if a.len() < 2 || b.len() < 2 {
        return point(diff, level);
    }
    let (na, nb) = (a.len() as f64, b.len() as f64);
    let (part_a, part_b) = (var_a / na, var_b / nb);
    let var = part_a + part_b;
    let df = if var > 0.0 {
        var * var / (part_a * part_a / (na - 1.0) + part_b * part_b / (nb - 1.0))
    } else {
        na + nb - 2.0
    };
    let mut out = Interval::t(diff, var.sqrt(), df, level);
    // Compare with the size of the means: a difference of zero is not flat.
    if var.sqrt() <= 10.0 * f64::EPSILON * mean_a.abs().max(mean_b.abs()) {
        out.bounds = None;
        out.note = Some("no variation between clusters, so no interval");
    }
    out
}

/// The ratio of two totals with a linearised variance over clusters.
fn ratio_interval(acc: &Clusters, level: f64) -> Interval {
    let sums = acc.parts.values().map(|p| (p[0].y.value(), p[0].x.value()));
    let parts: Vec<_> = sums.collect();
    let (y, x) = parts
        .iter()
        .fold((0.0, 0.0), |(y, x), p| (y + p.0, x + p.1));
    if parts.is_empty() {
        return Interval::none(level, "no known values");
    }
    if x == 0.0 {
        return Interval::none(level, "the denominator is zero");
    }
    let ratio = y / x;
    let clusters = parts.len() as f64;
    if parts.len() < 2 {
        return point(ratio, level);
    }
    let squares: f64 = parts
        .iter()
        .map(|p| ((p.0 - ratio * p.1) / x).powi(2))
        .sum();
    let se = (squares * clusters / (clusters - 1.0)).sqrt();
    Interval::t(ratio, se, clusters - 1.0, level)
}

fn counts(acc: &Clusters, arm: usize) -> Map<String, Value> {
    let sizes = || acc.parts.values().map(|p| p[arm].n).filter(|n| *n > 0);
    let n: u64 = sizes().sum();
    let mut out = Map::new();
    out.insert("clusters".into(), sizes().count().into());
    out.insert("n".into(), n.into());
    out.insert("unknown".into(), acc.unknown[arm].into());
    let share = sizes().max().map(|max| max as f64 / n as f64);
    out.insert("max_cluster_share".into(), json!(share));
    out
}

fn with_counts(interval: &Interval, acc: &Clusters) -> Value {
    let mut out = interval.json();
    out.extend(counts(acc, 0));
    out.insert("skipped".into(), acc.skipped.into());
    out.into()
}

fn with_arms(mut out: Map<String, Value>, acc: &Clusters) -> Value {
    for (arm, name) in ["a", "b"].into_iter().enumerate() {
        let mut part = counts(acc, arm);
        let means = arm_means(acc, arm);
        let mean = (!means.is_empty()).then(|| means.iter().sum::<f64>() / means.len() as f64);
        part.insert("mean".into(), json!(mean));
        out.insert(name.into(), part.into());
    }
    out.insert("skipped".into(), acc.skipped.into());
    out.into()
}

/// The share of runs that ended in one way up to a step (Aalen-Johansen), with
/// an infinitesimal jackknife over clusters. Runs that ended in another way
/// stay in the denominator; runs that still go on leave it at their last step.
#[derive(Debug, Default)]
pub(super) struct Runs {
    clusters: BTreeMap<Key, Vec<Run>>,
    /// `None` before the first row.
    at: Option<f64>,
    unknown: u64,
    skipped: u64,
    heap: usize,
}

/// The last step of a run, and how it ended.
type Run = (f64, u8);

impl Runs {
    pub(super) fn add(
        &mut self,
        step: Option<f64>,
        ended: Option<u8>,
        at: Option<f64>,
        key: Option<&[u8]>,
    ) -> Result<(), String> {
        self.set_at(at.ok_or("cuminc_ci: at must not be NULL")?)?;
        let (Some(step), Some(ended)) = (step, ended) else {
            self.unknown += 1;
            return Ok(());
        };
        let Some(key) = key else {
            self.skipped += 1;
            return Ok(());
        };
        // `+ 0.0` makes one step of -0 and 0.
        self.join(key, &[(step + 0.0, ended)]);
        Ok(())
    }

    fn set_at(&mut self, at: f64) -> Result<(), String> {
        let at = at + 0.0;
        if self.at.is_some_and(|known| known.total_cmp(&at).is_ne()) {
            return Err(
                "cuminc_ci: at must be the same for all rows of a group; GROUP BY it".into(),
            );
        }
        self.at = Some(at);
        Ok(())
    }

    fn join(&mut self, key: &[u8], new: &[Run]) {
        if !self.clusters.contains_key(key) {
            self.clusters.insert(key.into(), Vec::new());
            self.heap += key.len() + 2 * BLOCK;
        }
        if let Some(runs) = self.clusters.get_mut(key) {
            let before = runs.capacity();
            runs.extend(new);
            self.heap += (runs.capacity() - before) * size_of::<Run>();
        }
    }

    pub(super) fn heap(&self) -> usize {
        self.heap + nodes(&self.clusters)
    }

    /// The memory that [`Self::finish`] needs besides.
    pub(super) fn scratch(&self) -> usize {
        let n: usize = self.clusters.values().map(Vec::len).sum();
        n * (2 * size_of::<Run>() + 2 * size_of::<Hazard>())
    }

    pub(super) fn save(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(self.unknown.to_le_bytes());
        out.extend(self.skipped.to_le_bytes());
        // Without rows there is no `at`, and nothing to join.
        out.extend(self.at.unwrap_or(f64::NAN).to_le_bytes());
        for (key, runs) in &self.clusters {
            save_text(&mut out, key);
            out.extend((runs.len() as u64).to_le_bytes());
            for (step, ended) in runs {
                out.extend(step.to_le_bytes());
                out.push(*ended);
            }
        }
        out
    }

    pub(super) fn merge(&mut self, saved: &[u8]) -> Result<(), String> {
        let mut saved = Saved(saved);
        self.unknown += saved.u64()?;
        self.skipped += saved.u64()?;
        let at = saved.f64()?;
        if !at.is_nan() {
            self.set_at(at)?;
        }
        while !saved.0.is_empty() {
            let key = saved.text()?;
            let runs: Result<Vec<Run>, String> = (0..saved.u64()?)
                .map(|_| Ok((saved.f64()?, saved.bytes(1)?[0])))
                .collect();
            self.join(key, &runs?);
        }
        Ok(())
    }

    /// `None` if the time is up.
    pub(super) fn finish(&self, level: f64, expired: impl Fn() -> bool) -> Option<String> {
        let Some(at) = self.at else {
            return Some(no_rows(level));
        };
        let clusters: Vec<&[Run]> = self.clusters.values().map(Vec::as_slice).collect();
        let interval = incidence_interval(&clusters, at, level, expired)?;
        let runs = || clusters.iter().copied().flatten();
        let n = runs().count();
        let mut out = interval.json();
        out.insert("at".into(), json!(at));
        out.insert("clusters".into(), clusters.len().into());
        out.insert("n".into(), n.into());
        let ended = |way: u8| {
            runs()
                .filter(|(step, ended)| *ended == way && *step <= at)
                .count()
        };
        out.insert("ended".into(), ended(1).into());
        out.insert("ended_otherwise".into(), ended(2).into());
        out.insert("left_running".into(), ended(0).into());
        out.insert("unknown".into(), self.unknown.into());
        out.insert("skipped".into(), self.skipped.into());
        let largest = clusters.iter().map(|runs| runs.len()).max();
        let share = largest.map(|max| max as f64 / n as f64);
        out.insert("max_cluster_share".into(), json!(share));
        Some(Value::from(out).to_string())
    }
}

/// One step at which runs ended.
struct Hazard {
    step: f64,
    at_risk: f64,
    this: f64,
    any: f64,
    /// The share that has not ended before this step.
    going: f64,
}

/// `None` if the time is up.
fn incidence_interval(
    clusters: &[&[Run]],
    at: f64,
    level: f64,
    expired: impl Fn() -> bool,
) -> Option<Interval> {
    let mut runs: Vec<Run> = clusters.iter().copied().flatten().copied().collect();
    if runs.is_empty() {
        return Some(Interval::none(level, "no known values"));
    }
    runs.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut hazards: Vec<Hazard> = Vec::new();
    let (mut going, mut share) = (1.0, 0.0);
    let mut i = 0;
    while i < runs.len() && runs[i].0 <= at {
        let step = runs[i].0;
        let at_risk = (runs.len() - i) as f64;
        let (mut this, mut any) = (0.0, 0.0);
        while i < runs.len() && runs[i].0.total_cmp(&step).is_eq() {
            this += f64::from(u8::from(runs[i].1 == 1));
            any += f64::from(u8::from(runs[i].1 != 0));
            i += 1;
        }
        if any > 0.0 {
            hazards.push(Hazard {
                step,
                at_risk,
                this,
                any,
                going,
            });
            share += going * this / at_risk;
            going *= 1.0 - any / at_risk;
        }
    }
    if clusters.len() < 2 {
        return Some(point(share, level));
    }
    // How much the share moves with the weight of each cluster.
    let mut variance = 0.0;
    for cluster in clusters {
        if expired() {
            return None;
        }
        let mut own = cluster.to_vec();
        own.sort_by(|a, b| a.0.total_cmp(&b.0));
        let (mut d_going, mut d_share) = (0.0, 0.0);
        let mut next = 0;
        for h in &hazards {
            while next < own.len() && own[next].0 < h.step {
                next += 1;
            }
            let own_risk = (own.len() - next) as f64;
            let now = || {
                own[next..]
                    .iter()
                    .take_while(|run| run.0.total_cmp(&h.step).is_eq())
            };
            let own_this = now().filter(|run| run.1 == 1).count() as f64;
            let own_any = now().filter(|run| run.1 != 0).count() as f64;
            let (rate_this, rate_any) = (h.this / h.at_risk, h.any / h.at_risk);
            d_share +=
                d_going * rate_this + h.going * (own_this - rate_this * own_risk) / h.at_risk;
            d_going =
                d_going * (1.0 - rate_any) - h.going * (own_any - rate_any * own_risk) / h.at_risk;
        }
        variance += d_share * d_share;
    }
    let se = variance.sqrt();
    // A share near 0 or 1 needs bounds that stay between them.
    let log = share.ln();
    let half = normal_quantile(f64::midpoint(1.0, level)) * se / (share * log).abs();
    let flat = share <= 0.0 || share >= 1.0 || se <= 10.0 * f64::EPSILON;
    let bound = |shift: f64| (-(((-log).ln() + shift).exp())).exp();
    Some(Interval {
        estimate: Some(share),
        bounds: (!flat).then(|| (bound(half), bound(-half))),
        se: Some(se),
        df: None,
        level,
        note: flat.then_some("no variation between clusters, so no interval"),
    })
}

/// Two paths, aligned by the longest common subsequence of their labels.
#[derive(Debug, Default)]
pub(super) struct Paths {
    steps: [Vec<Step>; 2],
    heap: usize,
}

type Step = (i64, String);

impl Paths {
    pub(super) fn add(&mut self, arm: usize, step: i64, label: &str) -> Result<(), String> {
        let path = &mut self.steps[arm];
        if path.len() == MAX_PATH_STEPS {
            return Err(format!(
                "path_diff: a path has more than {MAX_PATH_STEPS} steps"
            ));
        }
        let before = path.capacity();
        path.push((step, label.to_owned()));
        self.heap += (path.capacity() - before) * size_of::<Step>() + label.len() + BLOCK;
        Ok(())
    }

    pub(super) fn heap(&self) -> usize {
        self.heap
    }

    /// The memory that [`Self::finish`] needs besides. Sorts the paths.
    pub(super) fn scratch(&mut self) -> usize {
        for path in &mut self.steps {
            path.sort_unstable();
        }
        let [a, b] = &self.steps;
        let (rows, cols) = Middle::of(a, b).size(a, b);
        let table = (rows + 1) * (cols + 1) * size_of::<u16>();
        let text = self.heap + (a.len() + b.len()) * 4 * size_of::<Value>();
        text + if rows.max(cols) > MAX_ALIGNED_STEPS {
            0 // refused by `align`
        } else {
            table
        }
    }

    pub(super) fn save(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for path in &self.steps {
            out.extend((path.len() as u64).to_le_bytes());
            for (step, label) in path {
                out.extend(step.to_le_bytes());
                save_text(&mut out, label.as_bytes());
            }
        }
        out
    }

    pub(super) fn merge(&mut self, saved: &[u8]) -> Result<(), String> {
        let mut saved = Saved(saved);
        for arm in 0..2 {
            for _ in 0..saved.u64()? {
                let step = saved.u64()?.cast_signed();
                let label = str::from_utf8(saved.text()?).map_err(|e| e.to_string())?;
                self.add(arm, step, label)?;
            }
        }
        Ok(())
    }

    /// Needs the order that [`Self::scratch`] made.
    pub(super) fn finish(&self) -> Result<String, String> {
        let [a, b] = &self.steps;
        let rows: Vec<Value> = align(a, b)?
            .into_iter()
            .map(|(i, j)| {
                let label = i.map(|i| &a[i].1).or_else(|| j.map(|j| &b[j].1));
                json!([i.map(|i| a[i].0), j.map(|j| b[j].0), label])
            })
            .collect();
        Ok(Value::from(rows).to_string())
    }
}

/// How many steps two paths share at the start and at the end.
struct Middle {
    head: usize,
    tail: usize,
}
impl Middle {
    fn of(a: &[Step], b: &[Step]) -> Self {
        let same = |i: usize, j: usize| a[i].1 == b[j].1;
        let short = a.len().min(b.len());
        let head = (0..short).take_while(|&i| same(i, i)).count();
        let tail = (0..short - head)
            .take_while(|&i| same(a.len() - 1 - i, b.len() - 1 - i))
            .count();
        Self { head, tail }
    }
    fn size(&self, a: &[Step], b: &[Step]) -> (usize, usize) {
        let ends = self.head + self.tail;
        (a.len() - ends, b.len() - ends)
    }
}

type Pair = (Option<usize>, Option<usize>);

fn align(a: &[Step], b: &[Step]) -> Result<Vec<Pair>, String> {
    let same = |i: usize, j: usize| a[i].1 == b[j].1;
    let middle = Middle::of(a, b);
    let (head, tail) = (middle.head, middle.tail);
    let (rows, cols) = middle.size(a, b);
    if rows.max(cols) > MAX_ALIGNED_STEPS {
        return Err(format!(
            "path_diff: more than {MAX_ALIGNED_STEPS} steps differ; compare a smaller range of steps"
        ));
    }
    // best[i][j]: the longest common part of what follows i and j.
    let width = cols + 1;
    let mut best = vec![0_u16; (rows + 1) * width];
    for i in (0..rows).rev() {
        for j in (0..cols).rev() {
            best[i * width + j] = if same(head + i, head + j) {
                best[(i + 1) * width + j + 1] + 1
            } else {
                best[(i + 1) * width + j].max(best[i * width + j + 1])
            };
        }
    }
    let mut out: Vec<Pair> = (0..head).map(|i| (Some(i), Some(i))).collect();
    let (mut i, mut j) = (0, 0);
    while i < rows || j < cols {
        if i < rows && j < cols && same(head + i, head + j) {
            out.push((Some(head + i), Some(head + j)));
            i += 1;
            j += 1;
        } else if j == cols || (i < rows && best[(i + 1) * width + j] >= best[i * width + j + 1]) {
            out.push((Some(head + i), None));
            i += 1;
        } else {
            out.push((None, Some(head + j)));
            j += 1;
        }
    }
    out.extend((0..tail).map(|k| (Some(head + rows + k), Some(head + cols + k))));
    Ok(out)
}
