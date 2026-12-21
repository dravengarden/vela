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
- Contract changes (`record`, the `vela query --json` output, exit codes,
  `contracts/` schemas, the ingest batch protocol, the `Logger` API) must update every SDK, the docs, and the
  bundled [skill](skills/vela/SKILL.md) together.

## Development environment

The repository pins Rust, Node, Go, and Python through Nix:

```bash
nix develop
```

Run every quality gate before opening a change:

```bash
nix develop -c just check
```

`just check` runs `cargo fmt --check`, `cargo clippy -D warnings`, and the
Rust tests (plus a `wasm32` build of `vela-observability-core`), the TypeScript typecheck,
tests, and build, `go vet` and `go test -race`, and the Python unit tests.
The Go, TypeScript, and Python ingest tests run against a debug build of the
CLI. Individual gates: `just check-rust`, `just check-ts`, `just check-go`,
`just check-python`.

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
rust/      Cargo workspace: vela-observability-core, vela-observability-fs, vela-observability-otlp, vela-observability-sources, vela-transport, vela-observability
go/        Go module github.com/dravengarden/vela/go (package vela)
ts/        vela-observability-core (entry "." and "./node")
python/    vela-sdk (src/vela_sdk)
contracts/ JSON Schemas and shared fixtures used by every SDK
docs/      Product documentation; docs/design/ holds the design records
skills/    Agent skill for the vela CLI
```

## Code style

- Rust 2024 edition; `cargo fmt` and `cargo clippy --all-targets` clean.
- Keep changes minimal and focused. Comments explain *why*, not *what*.
- SDKs have no runtime dependencies beyond the language standard library
  (`vela-observability-fs` depends on `zstd`).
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
`chore`. Scopes are a crate, SDK, or area, for example `fs`, `query`,
`otlp`, `sources`, `cli`, `go`, `ts`, `python`, `docs`. The body explains why
the change is needed and any non-obvious trade-off. Reference issues with
`Fixes #N` or `Refs #N`.

## Pull request checklist

- [ ] `nix develop -c just check` passes
- [ ] User-visible changes are listed in `CHANGELOG.md` under `## [Unreleased]`
- [ ] Docs, SDKs, and `skills/vela/` are updated together for contract changes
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
