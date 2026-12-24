---
description: Send severe logs and the results of rules to a signed webhook, and check when a rule would have fired.
---

# Send alerts

Vela can send a signed webhook when a severe log arrives, or when a rule over logs, spans or
metrics starts and stops to fire. Nothing leaves the machine until you configure it.

## Send to a webhook

```toml
[[remote.webhook]]
name = "critical-alerts"
url = "https://alerts.example.com/api/vela/webhook"
signing_secret_file = "/run/secrets/vela-webhook-secret"
min_severity = "fatal"
```

The file with the secret must have the mode `0600`. Test the way to your receiver with a
marked test event:

```bash
vela webhook test --config /etc/vela/vela.toml --sink critical-alerts
```

Vela removes secrets from the payload, sends at most 4,096 bytes, and adds an `evidence_ref`
that names the stream, trace and time to look at. It sends attributes only if
`allow_attributes` names them. All fields are in the
[configuration reference](../reference/configuration.md#remotewebhook).

## Alert on severe logs

Every log at or above `min_severity` is sent. The default is `fatal`, which are the OTLP
severity numbers 21 to 24. Most logging libraries stop at `ERROR` (17), so either set
`min_severity = "error"`, or send a fatal record:

- Go: `slog.Log(ctx, slog.LevelError+4, "primary db unreachable", slog.String("vela.episode_key", "db.primary.down"))`
- Rust: `tracing::error!` is `ERROR`. Send a record with `Severity::Fatal` through the
  OpenTelemetry `Logger`.

The attribute `vela.episode_key` says which records belong to the same problem. Vela sends
one alert for a problem in each `cooldown`, not one for each record, and at most
`max_events_per_hour`.

## Alert on a metric

A rule asks a question at each step and compares the answer. This one fires for each target
whose CPU use is above 90% for a minute, and stops when it was below 80% for half a minute:

```toml
[compute]
decision_journal = true

[[compute.rules]]
version = 1
id = "cpu-pressure"
input = "metric"
metric_query = "avg by (target_id) (cpu_usage)"
group_by = "target_id"
step_ms = 15000
lateness_ms = 5000
when = "value > 90.0"
for = 60000
clear_when = "value < 80.0"
clear_for = 30000
cooldown = 300000
severity = "fatal"
actions = ["critical-alerts"]
```

All times are milliseconds. `actions` names webhooks, and `severity` must reach the
`min_severity` of each. Check the rule before you start the
server:

```bash
vela rule check --config /etc/vela/vela.toml
```

- The query must give one number for each label set. Each label set is a problem of its own.
  Aggregate in the query, so that no two results have the same label.
- To notice that something stopped, use `when = "missing"` with `expected_keys`, `group_by`
  and a `missing_for` above zero.
- If metrics are missing, the rule waits. An alert that fires keeps firing.

Rules can also count logs and spans, and there are rules for burn rates of an objective. See
[RuleV1](../../contracts/rule-v1.md) and the
[burn rate example](../../examples/burn-rate-rule.toml).

## When would it have fired?

`vela replay` runs a rule over stored data and sends nothing:

```bash
vela replay --config /etc/vela/vela.toml --rule cpu-pressure --since 6h --json
```

It starts without a history, so begin early enough for the timers. With
`decision_journal = true`, `--mode decision` shows what the running server really decided.
Missing data makes the answer `partial`.

## Receive and verify a webhook

Every request follows `webhooks.velaAlert` in [`spec/openapi.yaml`](../../spec/openapi.yaml).
In your receiver:

1. Read the headers `X-Vela-Timestamp`, `X-Vela-Delivery-Id` and `X-Vela-Signature`, and the
   raw bytes of the body.
2. Refuse it if the timestamp is more than 300 seconds from now.
3. Compute `"sha256=" + hex(HMAC-SHA256(secret, timestamp + "." + raw_body))`, and compare it
   with the signature in constant time.
4. Parse the JSON. Refuse it if `X-Vela-Delivery-Id` is not the `event_id` in the body.
5. Remember the `event_id`, and ignore a request that you have seen: Vela tries again when
   it gets no answer.

```python title="verify.py"
import hashlib, hmac, json, time


def verify(headers, body: bytes, secret: bytes):
    """The event, or None if the request is not from Vela."""
    timestamp = headers["X-Vela-Timestamp"]
    if abs(time.time() - int(timestamp)) > 300:
        return None
    expected = "sha256=" + hmac.new(secret, timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, headers["X-Vela-Signature"]):
        return None
    payload = json.loads(body)
    return payload if payload["event_id"] == headers["X-Vela-Delivery-Id"] else None
```

Test your code with the signed example in
[`spec/vectors/webhook-signed.json`](../../spec/vectors/webhook-signed.json).
