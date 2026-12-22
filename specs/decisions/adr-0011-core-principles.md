---
type: adr
status: accepted
description: Set the principles that decide design questions, freeing AI to analyse, an API apart from its implementation, and storage that changes only for large gains.
---

# ADR 0011 — Core principles

## Status

Accepted. Where an older design record disagrees, this one decides.

## Context

Vela's main user is an AI agent that has a question about telemetry and
cannot see a dashboard. Features now arrive faster than the first design
expected: views, evaluations, new reducers. Without shared principles each
one would bring its own commands and would tie callers to the way it is
built.

## Decision

Vela exists to let an AI analyse as far as it is able to. Do not design for
the habits of human software: fixed dashboards, a short list of approved
metrics, one question at a time, or summaries because raw detail tires a
reader. An agent can write a program, test a hundred hypotheses, read a whole
trajectory and invent a method nobody planned. The tool must not be what stops
it.

- The AI is the first user, always. When what suits an agent and what suits a
  human reader conflict, in the API, the output, the documentation or the order
  of work, choose the agent. A view for humans is built on the same API and
  never shapes it. This is about whom Vela is designed for. The operator still
  decides what an agent may access and change.
- Give the agent building blocks and full access to the evidence. Do not decide
  in advance which analyses are worth making.
- When the plan cannot express an analysis, let the agent take the data to
  its own code and bring results back as data that can be queried again.
- An agent may define fields, measures, views and annotations by itself, and
  improve them. That needs no release of Vela.
- Report weak evidence, such as a small sample, together with the answer. Do
  not withhold the answer or prescribe a conclusion.
- Limits protect the host. An agent can see them and raise them for one
  question, up to what the operator allows. They are not opinions about what
  a reasonable question is.
- Do not take a convention over because other systems have it. Keep it when a
  test with agents shows that it helps.

The principles below serve this purpose. Apply them in order. An earlier one
wins over a later one.

### 1. Answers an agent can rely on

- Judge a query feature by how often an agent gets a correct answer with it,
  in how many calls and at what cost. Measure that before and after a change.
- The query layer may be complex inside if that makes it more correct, more
  expressive or easier to use. Complexity a caller has to know about counts
  against it.
- Never present a wrong or incomplete answer as a good one. Every answer
  states its coverage. An error says what was wrong and what would be valid.
- An agent can find out what exists, check a plan and learn its cost without
  running it.

### 2. The API says what to compute, never how

- A plan names inputs, fields, conditions, groups, measures, time and
  ordering. It does not name files, segments, indexes, views, threads or
  passes.
- The same plan has the same meaning whether it is answered from raw data, a
  view or a cache, on one host or several. An answer may describe how it was
  produced, for diagnosis. No caller needs that to read it.
- Resource limits and freshness are part of the question. They are stated in
  units a caller understands, such as bytes read, rows and age.

### 3. General operations before special features

- Extend the plan with an operation that composes with the others. Add a
  command for one domain only as a plan that is already written, so that its
  definition can be shown, changed and combined.
- Vela's core knows records, spans, samples, time and entities. Domains such
  as releases, agents or experiments are conventions and plans on top.
- Add operations, fields and functions without changing the meaning of a
  plan that already works. Refuse what is unknown. Never ignore it.

### 4. Storage stays, until a change is worth it

- Keep the format while it serves the queries. Change it when a measurement
  shows poor performance, or a new idea promises a large gain and a
  benchmark confirms it. Small gains do not justify a new format.
- Compatibility is not a goal. Do not keep readers or writers for old formats
  in the product, and do not let an old format limit a new one.
- When a format changes, migrate the data. The change includes its converter
  and is finished when the existing stores are converted. Convert into a new
  directory, so the original is there until the result is checked. Leave data
  behind only when it cannot be converted, and say so in the changelog.
- Data derived from other data, such as views and indexes, is rebuilt and
  never migrated.

### What does not change

The [honest coverage](adr-0004-offline-coverage.md),
[single owner with independent readers](adr-0001-plain-file-storage.md) and
[raw data stays on the host](adr-0010-cloudflare-native-hub.md) decisions
hold. Nothing here permits deleting raw data because a view covers it.

## Consequences

- A proposal for a query feature shows the plan an agent would write and how
  its correctness was tested, not only its speed.
- Views are not addressed by name in a query. The planner chooses them, and
  the result has to equal the one from raw data.
- Breaking the API or the format needs no transition period before 1.0. It
  needs a changelog entry, and a format change needs its converter.
- An agent's failure to use a feature correctly is a defect of the feature.
