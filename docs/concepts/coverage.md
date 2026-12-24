---
description: How every answer says what it could not see, and how to act on it in a script.
---

# Coverage

"No errors found" can mean two things: there were none, or nobody could look. Vela keeps the
two apart. Every answer has a *coverage*, which says how much of the evidence was read, and
the exit code of the command follows from it.

| Coverage | Meaning | Exit code |
| --- | --- | --- |
| `complete` | Everything in the range was read. Nothing is known to be missing | 0, or 3 if a limit [cut the answer](#truncated-is-something-else) |
| `partial` | Something is missing, and the reasons say what | 3 |
| `unverified` | A source answered that cannot prove that it sent everything, such as journald | 3 |
| `unavailable` | No source could be read | 1 |

So an empty answer with `complete` is a fact, and an empty answer with anything else is not.

## Where you see it

Text output ends with lines that begin with `#`, on the error stream:

```text
# coverage=partial rows=1 truncated=false
# requested range overlaps pruned data
```

With `--json` the same is in the fields `coverage`, `reasons`, `truncated` and
`sources_tried`.

## What makes an answer partial

- The range begins before the oldest record that is left. This is the most common reason.
- A file is damaged or cannot be read.
- A source in a combined query did not answer.
- A limit of time or of groups stopped the command before it had read everything.
- `vela pull` recorded a gap in the journal.

## Truncated is something else

`truncated: true` means that the answer was cut at `--limit` or `--max-bytes`. The evidence
was read, but you see only the newest records. The coverage can still be `complete`, but the
exit code is 3: 0 means that you see the whole answer.

Do not add up or count the rows of a truncated answer.

## What it does not say

Coverage is about what reached Vela and is known to be missing. It cannot know about a record
that an application dropped before it sent it, or that a sampler removed. A crash can lose
about the last second of logs without a trace of it. See
[Guarantees](../product-contract.md).

## In a script

Look at the exit code first, and at the reasons second:

```bash
vela query --data-dir /var/lib/vela --level error --from 30m --json > out.json
case $? in
  0) echo "complete" ;;
  3) jq -r '.coverage, .truncated, .reasons[]?' out.json ;;   # usable, but not all of it
  *) echo "no answer" >&2 ;;
esac
```

The exact rules for several sources are in the
[query language](../query-language.md#coverage-and-exit-codes).
