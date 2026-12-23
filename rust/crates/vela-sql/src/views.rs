//! The views over the tables, and the schema that an agent reads.

use anyhow::{Context as _, Result};
use datafusion::arrow::array::{Array as _, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::cast::as_string_array;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::memory_pool::MemoryPool;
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
macro_rules! requests {
    () => {
        r"
-- EXPERIMENTAL, as are `context`, `messages` and `transcript`: the contexts of agents.
-- One model request: a span with the lists of its messages, or whose operation is one.
-- A run is a conversation, or a trace without one. The previous request is the one that
-- `gen_ai.request.previous_response.id` names, or else the last one of the agent before it
-- (`previous_inferred`). Filters here do not change which one that is; --from does.
CREATE VIEW requests AS
SELECT
    trace_id,
    span_id,
    parent_span_id,
    ts_ms,
    duration_ms,
    status,
    service,
    run,
    agent,
    model,
    response_id,
    finish_reasons, -- JSON list
    input_tokens, -- all, with those of the cache
    cached_tokens,
    cache_write_tokens,
    output_tokens,
    messages, -- how many were sent, without instructions and tools
    previous['span_id'] AS previous_span_id,
    previous['inferred'] AS previous_inferred,
    previous['kept'] AS kept, -- messages, instructions and tools that both have
    previous['added'] AS added,
    previous['removed'] AS removed
FROM (
    SELECT
        *,
        previous_request(span_id, response_id, previous_response_id, agent, lists)
            OVER (PARTITION BY service, run ORDER BY ts_ns, span_id) AS previous
    FROM (
        SELECT
            trace_id, span_id, parent_span_id, ts_ms, ts_ns, duration_ms, status, service,
            first_text(attributes ->> 'vela.context.run',
                attributes ->> 'gen_ai.conversation.id', trace_id) AS run,
            COALESCE(attributes ->> 'gen_ai.agent.id', attributes ->> 'gen_ai.agent.name') AS agent,
            COALESCE(attributes ->> 'gen_ai.request.model',
                attributes ->> 'gen_ai.response.model') AS model,
            attributes ->> 'gen_ai.response.id' AS response_id,
            attributes ->> 'gen_ai.request.previous_response.id' AS previous_response_id,
            attributes ->> 'gen_ai.response.finish_reasons' AS finish_reasons,
            TRY_CAST(attributes ->> 'gen_ai.usage.input_tokens' AS BIGINT) AS input_tokens,
            TRY_CAST(attributes ->> 'gen_ai.usage.cache_read.input_tokens' AS BIGINT)
                AS cached_tokens,
            TRY_CAST(COALESCE(attributes ->> 'gen_ai.usage.cache_write.input_tokens',
                attributes ->> 'gen_ai.usage.cache_creation.input_tokens') AS BIGINT)
                AS cache_write_tokens,
            TRY_CAST(attributes ->> 'gen_ai.usage.output_tokens' AS BIGINT) AS output_tokens,
            json_length(attributes, 'vela.context.input')::BIGINT AS messages,
            context_lists(attributes ->> 'vela.context.instructions',
                attributes ->> 'vela.context.tools', attributes ->> 'vela.context.input') AS lists
        FROM spans
        -- A span of a whole agent call repeats the tokens of the requests in it.
        WHERE attributes ->> 'gen_ai.operation.name'
                IN ('chat', 'generate_content', 'text_completion')
            OR (attributes ->> 'vela.context.run' IS NOT NULL
                AND COALESCE(attributes ->> 'gen_ai.operation.name', '')
                    NOT IN ('invoke_agent', 'invoke_workflow'))
    )
)"
    };
}
macro_rules! context {
    () => {
        r"
-- What a request sent (`part` is instructions, tools or input) and got (output), in order.
CREATE VIEW context AS
SELECT
    trace_id,
    span_id,
    ts_ms,
    service,
    run,
    item['part'] AS part,
    item['position'] AS position, -- from 0 in its part
    item['message_id'] AS message_id
FROM (
    SELECT
        trace_id, span_id, ts_ms, service, attributes ->> 'vela.context.run' AS run,
        unnest(context_items(
            attributes ->> 'vela.context.instructions', attributes ->> 'vela.context.tools',
            attributes ->> 'vela.context.input', attributes ->> 'vela.context.output')) AS item
    FROM spans
    WHERE attributes ->> 'vela.context.run' IS NOT NULL
)"
    };
}
macro_rules! transcript {
    () => {
        r"
-- `context` with the messages. `missing` is true where the store has the message no longer.
CREATE VIEW transcript AS
SELECT
    c.trace_id, c.span_id, c.ts_ms, c.service, c.run, c.part, c.position, c.message_id,
    m.role, m.type, m.tool_call_ids, m.name, m.bytes, m.cut, m.body,
    m.message_id IS NULL AS missing
FROM context AS c
LEFT JOIN messages AS m
    ON m.message_id = c.message_id AND m.run = c.run AND m.service = c.service"
    };
}
const VIEWS: [&str; 7] = [
    annotations!(),
    trials!(),
    steps!(),
    samples!(),
    requests!(),
    context!(),
    transcript!(),
];

/// Creates the views. The tables must be there, and DDL still allowed.
pub(crate) async fn register(ctx: &SessionContext, memory: &Arc<dyn MemoryPool>) -> Result<()> {
    ctx.register_udf(json_remove());
    contexts::register(ctx, memory);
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
        requests!(),
        ";\n",
        context!(),
        ";\n",
        transcript!(),
        ";\n",
        include_str!("functions.txt")
    )
}

mod contexts;
#[cfg(test)]
mod tests;
mod through;
pub(crate) use through::through;
