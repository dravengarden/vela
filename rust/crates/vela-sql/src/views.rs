//! The views over the tables, and the schema that an agent reads.

use anyhow::{Context as _, Result};
use datafusion::arrow::array::{Array as _, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::cast::as_string_array;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::prelude::SessionContext;
use serde_json::Value;
use std::sync::Arc;

/// The views as they run and as `--schema` shows them.
macro_rules! annotations {
    () => {
        r"
-- One judgement about a trial or one of its steps. Give each a `vela.key` made of
-- the trial, the step, the name, the grader and its version: a later one replaces it.
CREATE VIEW annotations AS
SELECT
    ts_ms,
    received_ns,
    service,
    attributes ->> 'gen_ai.evaluation.name' AS name,
    TRY_CAST(attributes ->> 'gen_ai.evaluation.score.value' AS DOUBLE) AS score_value,
    attributes ->> 'gen_ai.evaluation.score.label' AS score_label,
    attributes ->> 'gen_ai.evaluation.explanation' AS explanation,
    attributes ->> 'vela.grader' AS grader,
    attributes ->> 'vela.grader.version' AS grader_version,
    attributes ->> 'vela.evidence' AS evidence,
    trace_id,
    span_id,
    vela_key,
    attributes,
    resource
FROM logs
WHERE event_name = 'gen_ai.evaluation.result'"
    };
}
macro_rules! trials {
    () => {
        r"
-- One run: a root span with `task.id` or `variant`.
CREATE VIEW trials AS
SELECT
    trace_id,
    ts_ms,
    end_ms,
    duration_ms,
    service,
    name,
    status,
    attributes ->> 'error.type' AS error_type,
    attributes ->> 'task.id' AS task_id,
    attributes ->> 'task.version' AS task_version,
    attributes ->> 'variant' AS variant,
    TRY_CAST(attributes ->> 'attempt' AS BIGINT) AS attempt,
    attributes ->> 'assignment' AS assignment, -- how the variant was chosen, e.g. random
    COALESCE(attributes ->> 'session.id', attributes ->> 'gen_ai.conversation.id') AS session_id,
    attributes,
    resource
FROM spans
WHERE parent_span_id IS NULL
    AND trace_id IS NOT NULL
    AND (attributes ->> 'task.id' IS NOT NULL OR attributes ->> 'variant' IS NOT NULL)"
    };
}
macro_rules! steps {
    () => {
        r"
-- What happened in a trace, in order: spans, their events, and logs without annotations.
-- Page with `trace_id = '...' AND step BETWEEN 1 AND 50`; cut long text with left(body, 500).
-- Late records move `step`; `span_id` stays.
CREATE VIEW steps AS
SELECT
    trace_id,
    CAST(ROW_NUMBER() OVER (
        PARTITION BY trace_id
        ORDER BY ts_ns, source, parent_span_id IS NOT NULL, end_ms DESC, span_id, position, name
    ) AS BIGINT) AS step,
    ts_ns / 1000000 AS ts_ms,
    CASE source WHEN 0 THEN 'span' WHEN 1 THEN 'event' ELSE 'log' END AS type,
    name,
    status, -- span status, or log level
    duration_ms,
    service,
    span_id,
    parent_span_id,
    body,
    attributes
FROM (
    SELECT
        trace_id, ts_ns, 0 AS source, 0 AS position, name, status, duration_ms, end_ms,
        service, span_id, parent_span_id, NULL AS body,
        json_remove(attributes, 'otel.span', 'events') AS attributes
    FROM spans
    WHERE trace_id IS NOT NULL
    UNION ALL
    SELECT
        trace_id, CAST(event ->> 'time_unix_nano' AS BIGINT), 1, position, event ->> 'name',
        NULL, NULL, NULL, service, span_id, parent_span_id, NULL, event ->> 'attributes'
    FROM (
        SELECT
            trace_id, service, span_id, parent_span_id,
            unnest(json_get_array(attributes, 'otel.span', 'events')) AS event,
            unnest(range(json_length(attributes, 'otel.span', 'events'))) AS position
        FROM spans
        WHERE trace_id IS NOT NULL
    )
    UNION ALL
    SELECT
        trace_id, ts_ns, 2, 0, event_name, level, NULL, NULL,
        service, span_id, NULL, body, attributes
    FROM logs
    WHERE trace_id IS NOT NULL AND event_name IS DISTINCT FROM 'gen_ai.evaluation.result'
)"
    };
}
macro_rules! samples {
    () => {
        r"
-- The samples of metrics, each with the one before it in its series: the input of
-- counter_rate and histogram_quantile. Any filter here leaves the growth right.
CREATE VIEW samples AS
SELECT
    ts_ms, series_id, service, name, kind, sample,
    lag(sample) OVER (PARTITION BY series_id, service, name, kind ORDER BY sample) AS before
FROM metrics"
    };
}
const VIEWS: [&str; 4] = [annotations!(), trials!(), steps!(), samples!()];

/// Creates the views. The tables must be there, and DDL still allowed.
pub(crate) async fn register(ctx: &SessionContext) -> Result<()> {
    ctx.register_udf(json_remove());
    for view in VIEWS {
        ctx.sql(view).await.context("create a view")?;
    }
    Ok(())
}

/// `json_remove(json, outer, inner)`: the object without `inner` in its `outer`.
fn json_remove() -> datafusion::logical_expr::ScalarUDF {
    let text = DataType::Utf8;
    create_udf(
        "json_remove",
        vec![text.clone(), text.clone(), text.clone()],
        text,
        Volatility::Immutable,
        Arc::new(
            |args: &[ColumnarValue]| -> DataFusionResult<ColumnarValue> {
                let args = ColumnarValue::values_to_arrays(args)?;
                let json = as_string_array(&args[0])?;
                let (outer, inner) = (as_string_array(&args[1])?, as_string_array(&args[2])?);
                let mut out = StringBuilder::with_capacity(json.len(), json.value_data().len());
                for i in 0..json.len() {
                    if json.is_null(i) || outer.is_null(i) || inner.is_null(i) {
                        out.append_null();
                    } else {
                        out.append_value(without(json.value(i), outer.value(i), inner.value(i)));
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(out.finish())))
            },
        ),
    )
}

fn without(json: &str, outer: &str, inner: &str) -> String {
    let mut value: Value = match serde_json::from_str(json) {
        Ok(value) => value,
        Err(_) => return json.to_owned(),
    };
    let object = value.get_mut(outer).and_then(Value::as_object_mut);
    if object.and_then(|object| object.remove(inner)).is_none() {
        return json.to_owned();
    }
    value.to_string()
}

/// Schema for people and agents: the answer of `vela sql --schema`.
#[must_use]
pub const fn schema_ddl() -> &'static str {
    concat!(
        include_str!("schema.sql"),
        annotations!(),
        ";\n",
        trials!(),
        ";\n",
        steps!(),
        ";\n",
        samples!(),
        ";\n",
        include_str!("functions.txt")
    )
}

#[cfg(test)]
mod tests;
mod through;
pub(crate) use through::through;
