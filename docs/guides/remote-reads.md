---
description: Answer queries over SSH or a local socket, limit what may be asked, and avoid an open network port.
---

# Read from other processes and hosts

Vela has no network port for queries. To read from another machine, use SSH. To let a local
program ask many questions quickly, use a Unix socket. Both speak the same protocol: one
line of JSON with a question, one line with the answer.

## Queries over SSH

`vela exec` reads one question from its input and prints the answer:

```bash
now=$(date +%s)000
echo '{"v":1,
  "operation":{"op":"logs","service":"checkout","min_level":"error"},
  "range":{"from_ms":'$((now - 3600000))',"to_ms":'$now'}}' | tr -d '\n' |
  ssh app@host.example.com vela exec --data-dir /var/lib/vela
```

`vela exec --hello --data-dir DIR` prints the operations and limits. The schema of a
question is [`query-v1.json`](../../contracts/query-v1.json).

For several hosts, describe them in a file and name one with
`--target`:

```toml title="targets.toml"
version = 1

[targets.node-a]
via = ["local"]
data_dir = "/var/lib/vela"

[targets.node-b]
via = ["ssh://node-b.example.com"]
services = ["api", "worker"]

[groups]
fleet = ["node-a", "node-b"]
```

```bash
vela status --targets targets.toml --target node-b --from 30m
vela slow top --targets targets.toml --target @fleet --from 30m
```

Vela also finds this file as `vela/targets.toml` in your configuration directory, or in
`/etc`. If a host does not answer, the answer of the others is `partial` and names it.

## Limit what may be asked

Give the reader a key that can only run `vela exec`, with a policy. In the
`authorized_keys` of the host:

```text
command="vela exec --policy /etc/vela/exec-policy.toml",restrict ssh-ed25519 AAAA... reader
```

```toml title="/etc/vela/exec-policy.toml"
version = 1
node = "node-a"
data_dir = "/var/lib/vela"
max_window_ms = 86400000
max_rows = 200
max_bytes = 65536
force_redact = true
allow_command_source = false
allowed_ops = ["status", "logs", "errors.top"]
```

A question outside of the policy is refused:

```text
Error: operation `sql` denied by policy
```

[`examples/exec-policy.toml`](../../examples/exec-policy.toml) has all operations but `sql`.
Add `"sql"` to allow it: a statement can read every log and span in the window.

## A query socket for local processes

Starting a process for each question takes time. `vela serve` can answer the same questions
on a Unix socket, many over one connection:

```toml
[server]
query_socket = "/run/vela/query.sock"
# Members of this group may connect (mode 0660). Without it only the own user may (0600).
# query_socket_group = "vela-readers"
# The same policy file as for vela exec
# query_policy = "/etc/vela/exec-policy.toml"
query_max_concurrent = 4
```

A client sends `{"hello":1}` and then one question for each line.

- The socket only answers questions. The server still needs a listener for telemetry,
  `http_listen` or `unix_socket`, and the two sockets must have different paths.
- The server checks the user and group of each client before it reads a byte, and closes the
  connection of anyone else.
- Queries on the socket have their own slots, from 1 to 64, so they do not hold up the
  arrival of telemetry.
- If the server is down, the socket is gone, but every `vela` command still reads the files.

## A hub for many hosts

There is no central server for several hosts yet. A
[hub](../../specs/changes/chg-n0s034-hub-cloudflare-native/spec.md) that receives alerts and
liveness, and passes queries on to each host, is planned. Until then use
[signed webhooks](alerts.md) for alerts and `vela exec` for reads.
