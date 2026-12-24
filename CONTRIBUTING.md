# Contributing to Vela

Thanks for considering a contribution. Vela is small on purpose: the bar for
new mechanisms is high, and a change that makes rare failures lossless at the
cost of application impact or complexity will be declined (see the
[limits](README.md#limits) Vela accepts).

## Before you write code

- **Open an issue first** for anything larger than a typo or a one-line fix.
- Check [ROADMAP.md](ROADMAP.md) to see whether the idea is planned, deferred,
  or a non-goal.
- Read [docs/product-contract.md](docs/product-contract.md) and
  [docs/architecture.md](docs/architecture.md) to see which guarantee and
  which component your change touches. The design rationale lives in
  [docs/design/](docs/design/overview.md).
- Contract changes (`record`, the `--json` output, exit codes, the schemas in `contracts/`)
  must update the specification, the docs and the bundled [skill](skills/vela/SKILL.md)
  together.

## Development environment

The repository pins all tools through Nix:

```bash
nix develop
```

Run every quality gate before opening a change:

```bash
nix develop -c just check
```

| Command | Checks |
| --- | --- |
| `just check-rust` | Format, Clippy, all Rust tests, and a `wasm32` build of `vela-observability-core` |
| `just check-edge` | The TypeScript bridge to the `wasm32` module |
| `just check-spec` | OpenAPI, the specifications, and that every document is in the [index](docs/INDEX.md) |
| `just check` | All of these |
| `just release-tooling-check` | Licenses, shell scripts, workflows, private strings, and the website |

### Documentation

The Markdown files in `docs/` are the one source of the website, and GitHub shows them as well.
`site/` turns them into pages with [Starlight](https://starlight.astro.build).

```bash
nix develop -c just site-check                    # build it, and check all links
nix develop -c just site-dev                      # a preview that follows your edits
```

- A new page needs a `description`, one heading of the first level, a line in
  [`docs/INDEX.md`](docs/INDEX.md) and a place in the menu, which is `site/nav.mjs`.
- Link to files, not to addresses: `[SQL](reference/sql.md#limits)`. The build fails if the file
  or the heading is not there.
- If you rename a page or a heading that others may link to, add it to `MOVED` in `site/nav.mjs`.
- Run each command that you show, and paste what it prints.
- A Mermaid diagram needs its drawing in `site/src/diagrams/`. The build says how to make it.

### Correctness campaigns

Linux correctness campaigns and `just sota` build the static musl CLI
(`nix build .#vela-static`) packaged by `.#release`. Reserve native Cargo
builds for development. Run all three checks for ten minutes with the
Prometheus binary in the bench shell:

```bash
nix develop .#bench -c just correctness 501 10
```

The arguments are the initial seed and minutes (defaults 501 and 10). Each
cycle prints its seed. Pass that seed and 0 minutes to replay one cycle.
The workload is seeded, but kernel scheduling and the precise point of a
process kill vary. Set `VELA` to an absolute binary path to test another
build with the same storage format. The raw sample reader and damage tests
always build from this checkout.

- Crash tests use temporary stores, loopback OTLP connections and SIGKILL.
  Both strict and grouped sync must preserve every acknowledged record in
  the page cache. This does not simulate power loss.
- Range queries compare point labels, evaluation times and values against
  Prometheus before compaction, on sealed blocks and after more writes. The
  common prefix must also match exactly between Vela reads, including step
  quality. The fixture spans midnight and includes a late sample. Vela
  includes a bounded predecessor in counter windows and uses elapsed time.
  Prometheus extrapolates to the endpoints. Each has a separate counter
  oracle. For raw selectors the harness checks the OTLP scope and maps
  Vela's service to Prometheus's job. The NaN series maps JSON null to NaN.
  Empty push windows may have unverified coverage. Their rows and timestamps
  must still match.
- Ordinary Cargo tests include a short damage sweep. To run more mutations
  alone, use `VELA_DAMAGE_SEED=501 VELA_DAMAGE_ROUNDS=20 nix develop -c cargo test --manifest-path rust/Cargo.toml --test robust_damage`.
  A watchdog bounds each sweep and Linux also limits address space. The
  Linux test writes a short attribute stream both with its original CRC
  and with the checksums recomputed, so both integrity and decoding run.

To check a reader change against an older binary of the same storage format:

```bash
nix develop -c just correctness-compare /path/to/old /path/to/new 701 10
```

Only OLD writes the temporary log, trace and metric stores. Both binaries
read each store while active, after sealing, after further writes and with
damaged columns. The comparison includes exit codes, coverage, reasons,
array order and scan statistics. Only top-level `throttled_ms` is excluded.
With damaged columns the new binary may also give the complete answer of the
undamaged store, if it did not need the damaged column.
After sealing, two resident servers also answer the same plans and range
queries twice, since they keep parsed dictionaries and postings in between.
Times and latencies of a run are left out there.
Set `OWN=1` when the storage format differs: each binary then writes its own
store from the same requests, and the damaged phase is left out.
Set `STORE` to an existing data root to skip generation and damage entirely.
Use a stationary snapshot so both readers see the same data. Replay a printed
seed with 0 minutes to run exactly one cycle.

## Repository layout

```text
rust/      Cargo workspace with all crates of the command
edge/      TypeScript bridge to the wasm32 module
contracts/ JSON Schemas and shared fixtures
spec/      OpenAPI and signing vectors
specs/     Specifications and decisions: what must hold, and which test checks it
docs/      Documentation; docs/design/ holds the design records
site/      The website
examples/  Configurations, and recipes for OpenTelemetry SDKs
skills/    Agent skill for the vela command
bench/     Benchmarks
```

## Code style

- Rust 2024 edition; `cargo fmt` and `cargo clippy --all-targets` clean.
- Keep changes minimal and focused. Comments explain *why*, not *what*.
- Never put private hostnames, internal domains, personal paths, or
  credentials in code, comments, fixtures, docs, or commit messages. Use
  `example.com` / `example.test` and generic paths such as
  `/var/lib/myapp/logs`.
- English only.

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/) in English:

```text
<type>(<scope>): <imperative summary, at most 72 characters>
```

Types: `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`,
`chore`. Scopes are a crate or an area, for example `fs`, `query`, `sql`,
`otlp`, `sources`, `cli`, `docs`. The body explains why
the change is needed and any non-obvious trade-off. Reference issues with
`Fixes #N` or `Refs #N`.

## Pull request checklist

- [ ] `nix develop -c just check` passes
- [ ] User-visible changes are listed in `CHANGELOG.md` under `## [Unreleased]`
- [ ] Docs and `skills/vela/` are updated together for contract changes
- [ ] `README.md` or `ROADMAP.md` is updated when a capability boundary changes
- [ ] No private hostnames, paths, or credentials were added

## Reporting bugs

Open a GitHub issue with the `vela --version` output, the operating system,
the exact command, and its JSON output (`--json`) or `vela stats --dir DIR
--json`. Report security problems privately as described in
[SECURITY.md](SECURITY.md).

## License

By submitting a contribution you agree that it is licensed under the
[MIT License](LICENSE).
