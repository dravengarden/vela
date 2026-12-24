---
description: Scrape Prometheus and OpenMetrics endpoints with vela pull, and check that no scrape is missing.
---

# Collect Prometheus metrics

`vela pull` reads Prometheus text and OpenMetrics endpoints and delivers the samples to
`vela serve`. It is a separate process, so the account that can reach your exporters needs
no access to the stored data.

If your application can send metrics with OpenTelemetry, you do not need this.

## 1. Give the server a socket

`vela pull` delivers over a Unix socket. In the configuration of the server:

```toml title="/etc/vela/vela.toml"
[server]
http_listen = "127.0.0.1:4318"
unix_socket = "/run/vela/pull.sock"
unix_socket_group = "vela-ingress"
```

## 2. Describe the endpoints

```toml title="/etc/vela/pull.toml"
socket = "/run/vela/pull.sock"
state_dir = "/var/lib/vela-pull"

[[prometheus]]
id = "node"
url = "http://127.0.0.1:9100/metrics"
interval_ms = 15000
timeout_ms = 5000
machine = "edge-1"
```

`id` names the target in all answers, so keep it the same. Several targets start at
different moments, and each has one scrape at a time.

Run `vela pull` as a user of its own that is in the group of the socket and owns
`state_dir`. It must not be able to read the data directory.

```bash
vela pull check --config /etc/vela/pull.toml
vela pull --config /etc/vela/pull.toml
```

`check` only reads the file. It connects to nothing.

## 3. Look for gaps

```bash
vela metrics targets --dir /var/lib/vela --from 5m --json
vela metrics gaps --dir /var/lib/vela --from 5m --json
```

Only a complete scrape says which series exist. If a scrape failed or was skipped, a missing
series does not mean that it is gone.

## Next

- [Query the metrics](../reference/metric-queries.md).
- [Alert on them](alerts.md#alert-on-a-metric).
- [Collect the systemd journal](journal.md) with the same process.
