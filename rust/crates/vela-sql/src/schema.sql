-- Vela read-only SQL. The dialect is Apache DataFusion 56 SQL with its functions, and those of
--   datafusion-functions-json. SHOW TABLES, DESCRIBE logs, SHOW FUNCTIONS LIKE 'date%' and
--   EXPLAIN [ANALYZE] work; DDL, DML, SET, COPY and files do not.
-- Time is a number, epoch milliseconds:
--   to_timestamp_millis(ts_ms) > now() - INTERVAL '1 hour'
--   date_bin(INTERVAL '5 minutes', to_timestamp_millis(ts_ms)) AS t
-- JSON columns are text:
--   attributes ->> 'a.b'                 text of the key "a.b" (dots are part of the key)
--   attributes -> 'a' ->> 'b'            nested; json_get_int / json_get_float / json_get_bool
--                                        (attributes, 'a', 'b') give numbers and booleans
--   unnest(json_get_array(x, 'list'))    a row for each element
--   body ~ 'regular expression'          and regexp_like, regexp_match; ~* ignores case
--   CAST(x AS DOUBLE), TRY_CAST(...)     text from ->> is not a number until it is cast
-- Older than the records: each [[views]] of the server is a table view_<name> with numbers of
--   logs and spans, also of those that are gone. SHOW TABLES lists them, and --schema with
--   --data-dir shows their columns. A row stands for `records` records, so write sum(records),
--   never count(*):
--   SELECT date_trunc('month', to_timestamp_millis(ts_ms)) AS t, sum(records) AS n,
--          histogram_quantile(0.95, duration_ms_hist) ->> 'value' AS p95 FROM view_http GROUP BY t

CREATE TABLE logs (
    ts_ms        BIGINT,  -- effective event timestamp (epoch ms)
    received_ns  BIGINT,  -- collector receipt timestamp (epoch ns)
    service      TEXT,    -- OTLP resource service.name
    level        TEXT,    -- trace | debug | info | warning | error | critical
    event_name   TEXT,    -- OTLP event_name (e.g. gen_ai.evaluation.result)
    trace_id     TEXT,
    span_id      TEXT,
    body         TEXT,    -- log body (string or JSON)
    attributes   TEXT,    -- JSON object; e.g. attributes ->> 'a.b'
    resource     TEXT,    -- JSON object of OTLP resource attributes
    scope        TEXT,    -- JSON object {name, version, attributes}
    vela_key     TEXT,    -- attributes['vela.key'] if present (latest-wins deduplicated)
    ts_ns        BIGINT   -- ts_ms with full precision (epoch ns)
);

CREATE TABLE spans (
    ts_ms          BIGINT,  -- span start timestamp (epoch ms)
    end_ms         BIGINT,  -- span end timestamp (epoch ms)
    duration_ms    DOUBLE,  -- span duration in milliseconds
    received_ns    BIGINT,  -- collector receipt timestamp (epoch ns)
    service        TEXT,
    name           TEXT,    -- span name
    kind           TEXT,    -- internal | server | client | producer | consumer
    status         TEXT,    -- unset | ok | error
    trace_id       TEXT,
    span_id        TEXT,
    parent_span_id TEXT,
    attributes     TEXT,    -- JSON object (includes otel.span metadata)
    resource       TEXT,    -- JSON object of OTLP resource attributes
    scope          TEXT,    -- JSON object {name, version, attributes}
    vela_key       TEXT,
    ts_ns          BIGINT   -- ts_ms with full precision (epoch ns)
);

-- EXPERIMENTAL. The messages of the requests of agents, each once in its run: also tools and
--   instructions. No filter on time, as many requests share one; see `context` and `transcript`.
CREATE TABLE messages (
    run            TEXT,    -- gen_ai.conversation.id, or the trace id
    message_id     TEXT,    -- digest of the content
    service        TEXT,
    role           TEXT,    -- user | assistant | tool | system ...; NULL for tool definitions
    type           TEXT,    -- types of its parts, joined by commas (text, tool_call ...), or tool
    tool_call_ids  TEXT,    -- JSON list of the tool calls and responses in it
    name           TEXT,    -- names of its tools, joined by commas
    bytes          BIGINT,  -- size of the whole message
    cut            BOOLEAN, -- body is only the beginning, as text
    body           TEXT     -- the message as JSON
);

CREATE TABLE metric_series (
    series_id    BIGINT,  -- deterministic 1-based id within this query snapshot
    service      TEXT,
    name         TEXT,    -- metric name
    kind         TEXT,    -- gauge | sum | histogram | exp_histogram
    temporality  TEXT,    -- delta | cumulative | NULL
    monotonic    BIGINT,  -- 1 | 0 | NULL (sum only)
    unit         TEXT,
    labels       TEXT,    -- JSON object of datapoint attributes
    resource     TEXT,    -- JSON object of OTLP resource attributes
    scope        TEXT     -- JSON object {name, version, attributes}
);

CREATE TABLE metrics (
    ts_ms        BIGINT,  -- sample timestamp (epoch ms)
    start_ms     BIGINT,  -- sample start timestamp (epoch ms)
    received_ns  BIGINT,  -- receipt timestamp (epoch ns)
    series_id    BIGINT,  -- joins metric_series.series_id
    service      TEXT,
    name         TEXT,
    kind         TEXT,    -- gauge | sum | histogram | exp_histogram
    value        DOUBLE,  -- numeric value (gauge/sum; NULL for histograms/stale)
    value_int    BIGINT,  -- exact i64 when integer-typed
    hist_count   BIGINT,  -- histogram observation count
    hist_sum     DOUBLE,  -- histogram observation sum
    hist_json    TEXT,    -- full explicit/exponential histogram JSON
    flags        BIGINT,  -- OTLP datapoint flags (1: no value, the series ended here)
    sample       TEXT     -- all of the row; see the view `samples`
);
