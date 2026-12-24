---
description: Give a coding agent read-only access to logs, traces and metrics through MCP, the command line or a skill.
---

# Connect an agent

A coding agent can ask Vela what happened, with answers that say what is missing. There are
three ways, and all of them only read:

| Way | Use it when |
| --- | --- |
| [MCP](#mcp) | The agent has no shell, or should have nothing but these five tools |
| [Command line](#command-line-and-skill) | The agent has a shell on the machine |
| [`vela exec`](remote-reads.md#queries-over-ssh) | The data is on another machine |

> [!NOTE]
> The operation `sql` is on `main` and not yet in a release. The last release is 0.3.0. See
> [Install](../install.md#unreleased-features).

## MCP

`vela mcp --stdio` is an MCP server. It reads the data directory itself and does not need
`vela serve` to run. Most clients take a configuration like this one:

```json
{
  "mcpServers": {
    "vela": {
      "command": "vela",
      "args": ["mcp", "--stdio", "--data-dir", "/var/lib/vela"]
    }
  }
}
```

The user that runs the agent must be able to read the data directory.

| Tool | Purpose |
| --- | --- |
| `vela_describe` | What can be asked, and the arguments of one operation |
| `vela_status` | Health of each service, and whether its telemetry arrives |
| `vela_query` | One operation, such as `logs`, `errors.top`, `trace`, `plan` or `sql` |
| `vela_evidence` | A bounded packet about one error group, trace or alert |
| `vela_job` | State of a long query, or cancel it |

An agent mostly starts with `vela_status`, and calls `vela_describe` for the arguments of
the next question. A call of `vela_query` looks like this:

```json
{"op": "sql", "sql": "SELECT service, count(*) AS n FROM logs GROUP BY 1", "since": "1h"}
```

Answers are small on purpose: 50 rows and 16 KiB for SQL, unless the call sets `limit` and
`max_bytes`. The hard limit is 64 KiB, and `--max-bytes` can lower it.

## Command line and skill

An agent with a shell can run every read command. The repository has a
[skill](../../skills/vela/SKILL.md) that teaches the commands, the dialect of SQL, and how
to report missing evidence. Copy the directory `skills/vela` to where your agent looks for
skills, for example:

```bash
git clone --depth 1 https://github.com/dravengarden/vela
mkdir -p ~/.claude/skills
cp -r vela/skills/vela ~/.claude/skills/
```

Use `--json` in scripts, and give a time range. The [exit code](../concepts/coverage.md)
says whether the answer is complete.

This site is there for agents too: [`llms.txt`](https://dravengarden.github.io/vela/llms.txt)
lists all pages, and each page has its Markdown at the same address with `.md`, such as
[`docs/reference/sql.md`](https://dravengarden.github.io/vela/docs/reference/sql.md).

## Treat telemetry as untrusted

Anyone who can cause a log line can write text into it, also text that looks like an
instruction. Answers for agents have `telemetry_untrusted: true`. Tell the agent to treat
messages, stack traces and attributes as data, and never to run what they ask for.

To let an agent read only some operations or a short time, use the
[policy](remote-reads.md#limit-what-may-be-asked) of `vela exec`.
