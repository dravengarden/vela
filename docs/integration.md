---
description: Send logs, traces and metrics from Python, Node.js, Go and Rust with the official OpenTelemetry SDKs.
---

# Connect an application

There is no Vela SDK. An application uses the official OpenTelemetry SDK of its language and
sends to `vela serve` on the same machine. If you leave Vela, you change one address.

You need a running collector: see [Get started](getting-started.md).

## Point the SDK at Vela

These variables work for every language:

```bash
export OTEL_SERVICE_NAME=my-api
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_RESOURCE_ATTRIBUTES=service.version=1.4.0,deployment.environment.name=production
```

`service.name` decides where the data is stored, and `service.version` lets you compare
releases. Set the protocol: some SDKs use gRPC by default, which Vela does not receive.

## Python

```bash
pip install opentelemetry-distro opentelemetry-exporter-otlp opentelemetry-instrumentation-logging
opentelemetry-instrument python app.py
```

Your code uses the `logging` module as always:

```python title="app.py"
import logging

logging.error("upstream timeout", extra={"http.route": "/v1", "latency_ms": 120})
```

Without the package `opentelemetry-instrumentation-logging`, logs are not sent. For traces of
your web framework and database, run `opentelemetry-bootstrap -a install`.

## Node.js

```bash
npm install @opentelemetry/api @opentelemetry/auto-instrumentations-node
node --require @opentelemetry/auto-instrumentations-node/register server.js
```

This sends traces of HTTP servers, clients and common libraries, and logs of Pino, Winston and
Bunyan. It does not send `console.log`.

In a browser or an edge worker, send JSON with `fetch` to an endpoint of your own that checks
who sends, and pass it on from there. The
[TypeScript example](../examples/typescript/README.md) has the code.

## Go

Set up the exporter once in `main()`, and use `log/slog` everywhere else:

```go
exp, err := otlploghttp.New(ctx, otlploghttp.WithInsecure()) // reads OTEL_EXPORTER_OTLP_ENDPOINT
lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewBatchProcessor(exp)))
defer lp.Shutdown(ctx)
slog.SetDefault(otelslog.NewLogger("my-api", otelslog.WithLoggerProvider(lp)))

// Anywhere in the code:
slog.ErrorContext(ctx, "upstream timeout", slog.String("http.route", "/v1"), slog.Int64("latency_ms", 120))
```

The [Go example](../examples/go/README.md) is a complete file with its imports.

## Rust

Set up `opentelemetry-otlp` and `opentelemetry-appender-tracing` once in `main()`, and use the
macros of `tracing` everywhere else:

```rust
tracing::error!(http.route = "/v1", latency_ms = 120, "upstream timeout");
```

The [Rust example](../examples/rust/README.md) has the dependencies and the setup.

## Check that it arrives

```bash
vela status --data-dir /var/lib/vela --service my-api --from 15m
vela query --data-dir /var/lib/vela --service my-api --from 15m
```

If nothing is there, look at `ingest` in `curl -s http://127.0.0.1:4318/stats`. If the numbers
are 0, the application did not send. If `traces_dropped_by_policy` grows, the
[trace mode](#configure-trace-evidence) drops your traces.

## What Vela receives

`vela serve` takes OTLP over HTTP, as Protobuf or JSON, also compressed with gzip:

| Address | Data | Default |
| --- | --- | --- |
| `POST /v1/logs` | Logs | On |
| `POST /v1/metrics` | Metrics | On |
| `POST /v1/traces` | Traces | **Off**, see [below](#configure-trace-evidence) |
| `GET /healthz`, `GET /stats` | State of the collector itself | On |

It listens on `127.0.0.1:4318`, on a Unix socket, or both. The address has no authentication, so
keep it on the machine.

## Configure trace evidence

Traces are off until you choose a mode:

```toml
[signals.traces]
mode = "errors_slow"
```

| Mode | Stores |
| --- | --- |
| `off` | Nothing |
| `errors_slow` | Failed spans, spans with an exception, and slow ones, with the spans above them |
| `summary` | Every span, with at most 16 attributes and without events |
| `full` | Every span with everything. Needed for [evals](concepts/evals.md) |

With `errors_slow`:

| Option under `signals.traces` | Effect |
| --- | --- |
| `slow_threshold_ms` | What is slow. 1,000 by default |
| `slow_threshold_by_kind` | A threshold for each kind, such as `{ server = 500 }` |
| `keep_if` | Stores more, by an expression |
| `retain_if` | Stores less, by an expression |
| `diagnostic_max_bytes` | How much of the attributes and events of a span stays, 2 to 16 KiB |
| `pending_ancestor_max_entries`, `pending_ancestor_ttl` | How long Vela remembers spans above a failed one that arrive later |

A healthy, fast request leaves no trace then, and the siblings of a failed span can be missing.
To know how many requests there were all the same, let Vela count them before it drops them:

```toml
[signals.traces.red_metrics]
enabled = true
include_release = true
```

These RED metrics (rate, errors, duration) are written every 15 seconds, and `vela status` and
`vela compare` use them. A service has at most 2,000 series, so use names of operations that
repeat, not ones with ids in them.

To record what an agent sends to its model, read
[See what an agent sent to its model](guides/agent-contexts.md).

## Errors and traces

`vela errors` groups failures, and it can show a trace for each if your application does this:

- **At an exception**, record an `exception` event on the current span with `exception.type`,
  `exception.message` and `exception.stacktrace`. Set the status to Error if the operation
  failed. The automatic instrumentation of Python and Node.js does it for the frameworks that it
  knows.
- **If you sample traces**, also send a log with the same attributes and the ids of the trace
  and span. One failure can then count twice.
- **Between services**, pass the header `traceparent` on. The SDKs do it for the HTTP clients
  that they know.

What counts as a failure:

| Record | Counts as |
| --- | --- |
| Span with the status Error | Failure |
| Span without a status, but with `error.type` | Failure |
| Span with the status Ok, or none, and an exception | Handled |
| Log with severity 17 or higher | Failure |
| Log with lower severity and exception attributes | Handled |

To find the trace of a request that a user complains about, return its id in the response.
Take the ids from the server span, not from a header of the request:

```http
Server-Timing: traceparent;desc="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
```

The 32 digits after `00-` are the trace id for `vela trace`. Do not let a shared cache keep such
a response.

### Do not harm the application

- Let the SDK send in batches from a bounded queue, with a short timeout. If Vela is down, the
  SDK drops telemetry and the application goes on.
- Never wait for the network in a panic hook, and call the hook that was there before.
- Remove passwords, personal data and request bodies before you log them. Vela removes text that
  looks like a credential, but knows only common forms.
- Keep stack traces short, for example 8 KiB.

## Metrics

Send gauges, sums and histograms with the SDK. Vela stores each sample.

- Sums and histograms need a temporality, delta or cumulative. SDKs set it.
- Metrics of the type summary are refused.
- If a request with delta metrics is sent again, it counts twice.

Read them with [metric queries](reference/metric-queries.md). For endpoints in the format of
Prometheus use [`vela pull`](guides/prometheus.md).

## Next

- [Find and compare errors](guides/errors.md)
- [Send alerts](guides/alerts.md)
- [Set how long data is kept](guides/retention.md)
