//! Answers a metric query of any length within the limits of one read.
use super::{Snapshot, metric_series};
use std::path::Path;
use vela_compute::Pacer;
use vela_compute::metric::{Checked, Cost, Dataset, Error, Grid, OUTPUT_BYTES, Output, error};
use vela_core::Coverage;

/// What a query has been answered with.
pub enum Answer {
    Steps(Output),
    /// There is no store that can be read, for the reasons in the snapshot.
    Unavailable(Snapshot),
}

/// Limits of what is in memory or read at a time. The others are of the answer,
/// or of a single step.
fn too_long(code: &str) -> bool {
    matches!(
        code,
        "max_scanned_samples"
            | "max_decoded_bytes"
            | "max_intermediate_bytes"
            | "max_window_samples"
            | "max_histogram_buckets"
            | "max_regex_work"
            | "max_evaluation_steps"
            | "max_output_samples"
    )
}

/// The steps of a grid that are still to be answered, as many at a time as the
/// limits permit. A step needs nothing but its own window, so it does not matter
/// which steps are answered together.
struct Parts {
    grid: Grid,
    next: u64,
    steps: u64,
    /// Steps at a time.
    size: u64,
}
impl Parts {
    fn new(grid: Grid) -> Self {
        let steps = grid.to_ms.saturating_sub(grid.from_ms) / grid.step_ms.max(1) + 1;
        Self {
            grid,
            next: 0,
            steps,
            size: steps,
        }
    }
    fn part(&self) -> Option<Grid> {
        let Grid {
            from_ms,
            to_ms,
            step_ms,
        } = self.grid;
        let end = self.next.saturating_add(self.size).min(self.steps);
        (self.next < self.steps).then(|| Grid {
            from_ms: from_ms + self.next * step_ms,
            to_ms: if end == self.steps {
                to_ms
            } else {
                from_ms + (end - 1) * step_ms
            },
            step_ms,
        })
    }
    fn done(&mut self) {
        self.next = self.next.saturating_add(self.size).min(self.steps);
    }
    /// Take fewer steps at a time. False if there is only one left.
    fn shorten(&mut self) -> bool {
        let now = self.size.min(self.steps - self.next);
        self.size = now.div_ceil(2);
        now > 1
    }
}

/// Answer a query that selects series. It fails at a limit only if a single step
/// is over it, or the answer.
pub fn metric_query(
    data_dir: &Path,
    plan: &Checked,
    grid: Grid,
    pace: &Pacer,
) -> Result<Answer, Error> {
    let limits = &plan.plan.limits;
    let mut parts = Parts::new(grid);
    let mut all: Option<Output> = None;
    let mut values = 0_u64;
    // What the metrics are said to be at the end, for parts from before that.
    let mut last: Option<Dataset> = None;
    // Each step has at least one.
    check_answer(parts.steps, limits.max_evaluation_steps)?;
    while let Some(part) = parts.part() {
        if last.is_none() && part.to_ms < grid.to_ms {
            last = Some(at_end(data_dir, plan, grid, pace));
        }
        let result = one(data_dir, plan, part, pace, last.as_ref());
        let out = match result {
            Ok(Part::Unavailable(snapshot)) => match all {
                None => return Ok(Answer::Unavailable(snapshot)),
                Some(_) => {
                    return Err(error(
                        "METRIC_STORE",
                        [0, 0],
                        "the store went away during the query, repeat it",
                    ));
                }
            },
            Ok(Part::Exhausted(_)) if !pace.expired() && parts.shorten() => continue,
            Err(e) if too_long(e.code) && !pace.expired() && parts.shorten() => continue,
            Ok(Part::Answer(out) | Part::Exhausted(out)) => out,
            Err(e) => return Err(e),
        };
        parts.done();
        // An estimate of a part can be far more than what it has.
        let rows = out.steps.iter().flat_map(|step| &step.rows);
        values += rows.map(|row| row.samples.len() as u64).sum::<u64>();
        let memory = limits
            .max_intermediate_bytes
            .min(pace.limits.max_memory_bytes as u64);
        check_answer(values, limits.max_output_samples.min(memory / OUTPUT_BYTES))?;
        let truncated = out.truncated;
        match &mut all {
            None => all = Some(out),
            Some(all) => {
                all.coverage = all.coverage.max(out.coverage);
                all.reasons.extend(out.reasons);
                all.steps.extend(out.steps);
                all.truncated |= out.truncated;
                all.throttled_ms = out.throttled_ms;
            }
        }
        if truncated {
            break;
        }
    }
    Ok(Answer::Steps(all.expect("a grid has a step")))
}

fn check_answer(count: u64, limit: u64) -> Result<(), Error> {
    if count <= limit {
        return Ok(());
    }
    Err(Error {
        estimate: Some(count),
        limit: Some(limit),
        ..error(
            "max_output_samples",
            [0, 0],
            "narrow selector, aggregate or increase step",
        )
    })
}

/// What a query would cost: of its most expensive part, and how many parts there
/// are. Nothing is evaluated.
pub fn metric_explain(
    data_dir: &Path,
    plan: &Checked,
    grid: Grid,
    pace: &Pacer,
) -> Result<(Snapshot, Option<Cost>, usize), Error> {
    let mut parts = Parts::new(grid);
    let mut most: Option<(Snapshot, Option<Cost>)> = None;
    let mut count = 0;
    while let Some(part) = parts.part() {
        let (snapshot, _, cost) = match metric_series(data_dir, plan, part, pace, true) {
            Err(e) if too_long(e.code) && !pace.expired() && parts.shorten() => continue,
            result => result?,
        };
        parts.done();
        count += 1;
        if snapshot.coverage == Coverage::Unavailable {
            return Ok((snapshot, cost, count));
        }
        let bytes = |cost: &Option<Cost>| cost.as_ref().map(|c| c.intermediate_bytes);
        if most.as_ref().is_none_or(|(_, m)| bytes(m) < bytes(&cost)) {
            most = Some((snapshot, cost));
        }
    }
    let (snapshot, cost) = most.expect("a grid has a step");
    Ok((snapshot, cost, count))
}

enum Part {
    Answer(Output),
    /// The answer lacks samples, as they were more than fit.
    Exhausted(Output),
    Unavailable(Snapshot),
}
/// The last step of a grid. If it cannot be read, a part will tell why.
fn at_end(data_dir: &Path, plan: &Checked, grid: Grid, pace: &Pacer) -> Dataset {
    let from_ms = grid.to_ms;
    let mut data = Dataset::default();
    if let Ok((_, series, _)) = metric_series(data_dir, plan, Grid { from_ms, ..grid }, pace, false)
    {
        let _ = data.load_series(plan, series, pace);
    }
    data
}
fn one(
    data_dir: &Path,
    plan: &Checked,
    grid: Grid,
    pace: &Pacer,
    last: Option<&Dataset>,
) -> Result<Part, Error> {
    let (snapshot, series, _) = metric_series(data_dir, plan, grid, pace, false)?;
    if snapshot.coverage == Coverage::Unavailable {
        return Ok(Part::Unavailable(snapshot));
    }
    let mut data: Dataset = snapshot.evidence();
    if let Some(last) = last {
        data.declared_as(last);
    }
    if let Err(e) = data.load_series(plan, series, pace) {
        // The series that did not fit can say what the metrics are.
        return Err(if data.exhausted && last.is_none() {
            error(
                "max_intermediate_bytes",
                e.span,
                "narrow selector or shorten the window",
            )
        } else {
            e
        });
    }
    let exhausted = data.exhausted;
    let out = plan.run(grid, &data, pace)?;
    Ok(if exhausted {
        Part::Exhausted(out)
    } else {
        Part::Answer(out)
    })
}
