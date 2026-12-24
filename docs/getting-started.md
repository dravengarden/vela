---
description: Install Vela, store a first record, and read an answer together with its coverage.
---

# Get started

This guide takes one log record from an HTTP request to an answer. It takes five minutes, and
you need `curl` and a Linux or Apple silicon machine.

## 1. Install the command

With [Nix](https://nixos.org/download/):

```bash
nix profile install github:dravengarden/vela
vela --version
```

Without Nix, [build it with Cargo](install.md#cargo).

## 2. Start the collector

Save this as `vela.toml`:

```toml title="vela.toml"
machine = "dev"

[storage]
data_dir = "vela-data"

[signals.traces]
mode = "errors_slow"
```

Check the file, then start the collector:

```bash
vela config check --file vela.toml
vela serve --config vela.toml
```

```text
config OK: vela.toml
vela serve listening on http://127.0.0.1:4318
```

Port 4318 is the standard port of OpenTelemetry over HTTP. Only programs on this machine can
reach it.

## 3. Send a record

In a second terminal, send one error in the standard OTLP format:

```bash
curl -sS http://127.0.0.1:4318/v1/logs \
  -H 'content-type: application/json' \
  -d '{"resourceLogs":[{
    "resource":{"attributes":[
      {"key":"service.name","value":{"stringValue":"checkout"}}]},
    "scopeLogs":[{"logRecords":[{
      "timeUnixNano":"'"$(date +%s)"'000000000",
      "severityNumber":17,
      "severityText":"ERROR",
      "body":{"stringValue":"payment timed out"}}]}]}]}'
```

The collector replies `{}`. An application with an OpenTelemetry SDK sends the same thing once
you point it at this address.

## 4. Ask a question

```bash
vela query --data-dir vela-data --service checkout --level error
```

```text
1797468854000 error    checkout - payment timed out
# coverage=complete records=1 truncated=false
```

Now stop the collector and run the query again. The answer is the same, because the command
reads the files directly.

## 5. Read the coverage

The last line says how far to trust the answer. `complete` means that Vela read everything in
the range. An empty answer with `complete` means that there was nothing. An empty answer with
any other value means that something is missing, and the exit code is not 0.
[Coverage](concepts/coverage.md) explains this in five minutes, and everything else in Vela
builds on it.

## Next steps

- [Connect your application](integration.md) with an OpenTelemetry SDK.
- [Compare two versions of an agent](tutorials/compare-agent-variants.md), if you build agents.
- [Keep numbers longer than records](guides/views.md), if you want to look back a year.
- [Give a coding agent access](guides/connect-an-agent.md) to what you store.
