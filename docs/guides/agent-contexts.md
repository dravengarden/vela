---
description: Read the messages of each model request, find what an agent removed from its context, and what that cost.
---

# See what an agent sent to its model

An agent sends a list of messages with each model request, and often edits that list: it
adds results of tools, and removes or shortens old ones. This guide shows what a model saw
at a request, what was removed, and what it cost.

> [!WARNING]
> The tables on this page are **experimental**: names and columns can still change. They are
> on `main` and not yet in a release. The last release is 0.3.0. See
> [Install](../install.md#unreleased-features).

## Record the messages

1. Store traces in full:

   ```toml
   [signals.traces]
   mode = "full"
   ```

2. Let your instrumentation record the content of messages. OpenTelemetry leaves this off
   by default, and each library has its own switch for it.

Vela reads the attributes `gen_ai.input.messages`, `gen_ai.system_instructions`,
`gen_ai.tool.definitions` and `gen_ai.output.messages`. It stores each message once for its
run, so that a long conversation does not repeat itself in every span. How this looks on
disk is in [OpenTelemetry mapping](../otel-mapping.md#contexts-of-agents).

Messages can hold personal data and secrets. Vela removes text that looks like a credential
before it stores a record, but knows only common forms. Protect the data directory like the
conversation itself.

## Try it with an example

The outputs on this page come from an invented agent that fixes a bug, twice. The first run
keeps everything in its context. The second run removes a file, and then reads it again. To
follow along, save the two files in an empty directory. Your ids differ.

```toml title="vela.toml"
machine = "demo"

[server]
http_listen = "127.0.0.1:4318"

[storage]
data_dir = "data"

[signals.traces]
mode = "full"
```

```python title="coder.py"
import json, secrets, time, urllib.request

URL = "http://127.0.0.1:4318"           # http_listen of vela.toml


def text(role, content):
    return {"role": role, "parts": [{"type": "text", "content": content}]}


def tool(call_id, name, response):
    """What an agent adds after a tool call: the call, and its result."""
    return [{"role": "assistant", "parts": [{"type": "tool_call", "id": call_id, "name": name}]},
            {"role": "tool", "parts": [{"type": "tool_call_response", "id": call_id, "name": name,
                                        "response": response}]}]


def run(task, requests, status):
    """One run: a root span, and a child span for each (messages, input tokens, cached tokens)."""
    trace_id, root_id = secrets.token_hex(16), secrets.token_hex(8)
    start = time.time_ns() - 60 * 10**9

    def span(name, span_id, parent, begin, seconds, values, code=0):
        return {"traceId": trace_id, "spanId": span_id, "parentSpanId": parent, "name": name, "kind": 1,
                "startTimeUnixNano": str(begin), "endTimeUnixNano": str(begin + seconds * 10**9),
                "status": {"code": code}, "attributes": [
                    {"key": k, "value": {"intValue": str(v)} if isinstance(v, int)
                     else {"stringValue": v if isinstance(v, str) else json.dumps(v)}}
                    for k, v in values.items()]}

    spans = [span("fix bug", root_id, "", start, 30, {"task.id": task}, status)]
    for n, (messages, tokens, cached) in enumerate(requests):
        spans.append(span("chat", secrets.token_hex(8), root_id, start + n * 5 * 10**9, 2, {
            "gen_ai.operation.name": "chat", "gen_ai.input.messages": messages,
            "gen_ai.usage.input_tokens": tokens, "gen_ai.usage.cache_read.input_tokens": cached}))
    resource = {"attributes": [{"key": "service.name", "value": {"stringValue": "coder"}}]}
    body = {"resourceSpans": [{"resource": resource, "scopeSpans": [{"spans": spans}]}]}
    urllib.request.urlopen(urllib.request.Request(
        URL + "/v1/traces", json.dumps(body).encode(), {"content-type": "application/json"})).read()


ask = [text("user", "Fix the failing test.")]
read = tool("call-1", "read_file", "def total(items): return sum(items[1:])")
test = tool("call-2", "run_tests", "1 failed: total([1, 2]) == 3")
again = tool("call-3", "read_file", "def total(items): return sum(items[1:])")

# This run keeps everything.
run("bug-1", [(ask, 1000, 0), (ask + read, 5000, 1000), (ask + read + test, 5500, 5000)], 1)
# This one removes the file from its context, and has to read it again.
run("bug-2", [(ask, 1000, 0), (ask + read, 5000, 1000), (ask + test, 1500, 1000),
              (ask + test + again, 5500, 1500)], 2)
```

Start the server in one terminal, and send the runs from another:

```bash
vela serve --config vela.toml
```

```bash
python3 coder.py
```

## List the requests

`requests` has one row for each model request, and compares it with the one before:

```bash
vela sql --data-dir data "
SELECT span_id, messages, kept, added, removed, input_tokens, cached_tokens
FROM requests WHERE run IN (SELECT trace_id FROM trials WHERE task_id = 'bug-2')
ORDER BY ts_ms"
```

```text
span_id           messages  kept  added  removed  input_tokens  cached_tokens
c27ef35f4dad27c9  1         NULL  NULL   NULL     1000          0
eb83268194ecf231  3         1     2      0        5000          1000
038dc5ddfec75525  3         1     2      2        1500          1000
2121cb5951f200a5  5         3     2      0        5500          1500
```

The third request kept one message and removed two.

## What did the model see?

`transcript` has the messages of a request in their order. Take a `span_id` from the list above:

```sql
SELECT part, position, role, name, missing, left(body, 500) AS body
FROM transcript
WHERE span_id = '038dc5ddfec75525' AND part <> 'output'
ORDER BY array_position(['instructions', 'tools', 'input'], part), position;
```

```text
part   position  role       name       missing  body
input  0         user       NULL       false    {"parts":[{"content":"Fix the failing test.","type":"text"}],"role":"user"}
input  1         assistant  run_tests  false    {"parts":[{"id":"call-2","name":"run_tests","type":"tool_call"}],"role":"assistant"}
input  2         tool       run_tests  false    {"parts":[{"id":"call-2","name":"run_tests","response":"1 failed: total([1, 2]) == 3","type":"tool_call_response"}],"role":"tool"}
```

## What did an edit remove?

Was the same content read again later? The same result of another tool call is another
message, so this query compares the responses:

```sql
WITH gone AS (
    SELECT r.run, r.span_id, r.ts_ms, c.message_id
    FROM requests r JOIN context c ON c.span_id = r.previous_span_id AND c.run = r.run
    WHERE r.removed > 0 AND c.part = 'input'
        AND NOT EXISTS (SELECT 1 FROM context n
            WHERE n.span_id = r.span_id AND n.run = r.run AND n.message_id = c.message_id)
), results AS (
    SELECT m.run, m.message_id, m.name, f.first_ms,
        json_get_json(m.body, 'parts', 0, 'response') AS response
    FROM messages m JOIN (SELECT run, message_id, min(ts_ms) AS first_ms
        FROM context GROUP BY run, message_id) f USING (run, message_id)
    WHERE m.type = 'tool_call_response'
)
SELECT g.run, g.span_id, old.message_id, old.name,
    EXISTS (SELECT 1 FROM results new WHERE new.run = g.run AND new.response = old.response
        AND new.first_ms >= g.ts_ms) AS again
FROM gone g JOIN results old USING (run, message_id)
ORDER BY g.run, g.ts_ms, old.name;
```

```text
run                               span_id           message_id                        name       again
cf0f12575c565e839df10a7a5b8482b6  038dc5ddfec75525  4814d9ac8af856dcec105582fde6f0df  read_file  true
```

`again` is true: the agent removed the content of a file, and read the same content once more.

## What did an edit cost?

A provider caches the beginning of a context. An edit in the middle loses the cache of
everything after it. How many cached tokens did it lose, and how many tokens did it save?

```sql
SELECT r.span_id, r.removed, r.added,
    p.input_tokens - r.cached_tokens AS cache_lost,
    p.input_tokens - r.input_tokens AS smaller_by
FROM requests r JOIN requests p ON p.run = r.run AND p.span_id = r.previous_span_id
WHERE r.removed > 0;
```

```text
span_id           removed  added  cache_lost  smaller_by
038dc5ddfec75525  2        2      4000        3500
```

The request was 3500 tokens smaller, but 4000 tokens that were known before had to be read
without the cache.

## Do failed runs remove more?

This compares runs that ended with an error with the others. It needs `task.id` or
`variant` on the root span, see [Trials, steps and judgements](../reference/evals.md).

```sql
SELECT t.status, m.name, count(DISTINCT t.trace_id) AS runs, count(m.message_id) AS n
FROM trials t LEFT JOIN (
    SELECT r.trace_id, c.message_id, r.run, r.service
    FROM requests r JOIN context c ON c.span_id = r.previous_span_id AND c.run = r.run
    WHERE r.removed > 0 AND c.part = 'input'
        AND NOT EXISTS (SELECT 1 FROM context n
            WHERE n.span_id = r.span_id AND n.run = r.run AND n.message_id = c.message_id)
) gone USING (trace_id)
LEFT JOIN messages m ON m.message_id = gone.message_id AND m.run = gone.run
    AND m.service = gone.service
GROUP BY t.status, m.name ORDER BY t.status, m.name;
```

```text
status  name       runs  n
error   read_file  1     2
ok      NULL       1     0
```

The failed run removed two messages of `read_file`, the call and its result. The other
removed none.

## Columns

| Table | Rows |
| --- | --- |
| `requests` | A model request: tokens, the previous request, and how many messages were `kept`, `added` and `removed` since then |
| `context` | A message of a request: `part` (`instructions`, `tools`, `input`, `output`), `position` from 0, `message_id` |
| `messages` | A message, once in its run, with its text in `body` |
| `transcript` | `context` with the columns of `messages`, and `missing` |

`requests` has `trace_id`, `span_id`, `parent_span_id`, `ts_ms`, `duration_ms`, `status`,
`service`, `run`, `agent`, `model`, `response_id`, `finish_reasons`, `input_tokens`,
`cached_tokens`, `cache_write_tokens`, `output_tokens`, `messages`, `previous_span_id`,
`previous_inferred`, `kept`, `added` and `removed`.

`transcript` has `trace_id`, `span_id`, `ts_ms`, `service`, `run`, `part`, `position` and
`message_id` of `context`, then `role`, `type`, `tool_call_ids`, `name`, `bytes`, `cut` and
`body` of `messages`, and `missing`. `vela sql --schema` explains each one.

A span with `gen_ai.operation.name` of `chat`, `generate_content` or `text_completion` is in
`requests` also without messages. A span of a whole agent call (`invoke_agent`,
`invoke_workflow`) is not, as it repeats the tokens of its requests; its messages are in
`context`.

## Read the numbers right

- A **run** is a `gen_ai.conversation.id`, or a trace without one. Join messages by
  `service`, `run` and `message_id`.
- The previous request is the one that `gen_ai.request.previous_response.id` names. If it is
  not in the run, it is the last request of the same agent that began before, and
  `previous_inferred` is true. Doubt that one where an agent sends requests in parallel.
- `kept`, `added` and `removed` count instructions, tools and input. A changed message is one
  that was removed and one that was added. They are `NULL` if one of the two contexts is not known.
- If a client sends only what is new because the provider keeps the rest, the store has only
  that, and `removed` counts the rest.
- `input_tokens` has the cached tokens in it, as OpenTelemetry asks for. Check that your client does so.
- `name` of a tool result is `NULL` unless your instrumentation writes a `name` into the
  `tool_call_response`, as the example does. The call always has one, and both have the same
  `tool_call_ids`.
- `missing` is true where the store has the message no longer. Such rows stay, so count them
  before you say what a model saw.
- `--from` hides earlier requests, so the first one after it has no previous one. A filter in
  the statement does not. Messages are found up to a day before `--from`, and after `--to`.
- Only `body` makes a query read the text of messages. Leave it out where `role`, `name` or
  `bytes` is enough.
