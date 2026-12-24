---
description: Install, upgrade and remove the vela command with Nix, Cargo or a release archive.
---

# Install

Vela is one executable, `vela`. It is the collector (`vela serve`) and all commands that read.

## Which version

> [!IMPORTANT]
> The last release is **0.3.0**, from when Vela was still called Clio. Its command is `clio`.
> These pages describe `main`, so install from there with Nix or Cargo until the next release.

### Unreleased features

These are on `main` and not in 0.3.0:

- [SQL](reference/sql.md) with `vela sql`
- [Views](concepts/views.md), which keep numbers after the records are gone
- The tables and [statistics functions](reference/statistics.md) for [evals](concepts/evals.md)
- `[limits]`, `vela pull status`, `vela maintain --verify` and more, all in the
  [changelog](../CHANGELOG.md)

`vela --version` prints `0.4.0-dev` for a build of `main`. An older build of it says `0.3.0`;
to check that such a build has these features, run `vela sql --schema`.

`main` stores data in another format than 0.3.0, and does not read the old one. Read
[Move away stores of another version](guides/troubleshooting.md#move-away-stores-of-another-version)
before you upgrade.

## Platforms

| Target | Binary |
|---|---|
| `x86_64-unknown-linux-musl` | Static, runs on any Linux distribution |
| `aarch64-unknown-linux-musl` | Static, runs on any Linux distribution |
| `aarch64-apple-darwin` | macOS 11 or newer, Apple silicon |

Collecting the systemd journal needs Linux. Other platforms can build from source.

## Nix

```bash
nix profile install github:dravengarden/vela
vela --version
```

This is the current `main`. To stay on one state, name its commit:
`github:dravengarden/vela/<commit>`. To run it once without installing:

```bash
nix run github:dravengarden/vela -- --version
```

## Cargo

You need Rust 1.97 or newer and a C compiler. The build takes several minutes.

```bash
cargo install --locked --git https://github.com/dravengarden/vela vela-observability
vela --version
```

## Release archive

Releases after 0.3.0 have an archive for each target on
<https://github.com/dravengarden/vela/releases>, with a `.sha256` file next to it. Set the
version that you want, then download, verify and install:

```bash
version=X.Y.Z
target=x86_64-unknown-linux-musl   # or aarch64-unknown-linux-musl, aarch64-apple-darwin
gh release download "v$version" --repo dravengarden/vela \
  --pattern "vela-$version-$target.tar.gz*"
sha256sum -c "vela-$version-$target.tar.gz.sha256"   # macOS: shasum -a 256 -c
tar -xzf "vela-$version-$target.tar.gz"
install -m 0755 "vela-$version-$target/vela" ~/.local/bin/vela
vela --version
```

Without the GitHub CLI, download both files from the page of the release. Each archive has
exactly `vela`, `LICENSE` and `README.md` in one directory.

Linux binaries are built in pinned Nix environments. Those for macOS are built on a Mac and
signed. Every archive is checked for private paths and strings before it is published.

## Upgrade

Install the new version the same way, then restart `vela serve`. Read the
[changelog](../CHANGELOG.md) first: before 1.0, a version can change the format of the stored
data. If it does, the server does not start, and says which directories to move away.

## Remove

| Installed with | Remove with |
|---|---|
| Nix | `nix profile remove vela` |
| Cargo | `cargo uninstall vela-observability` |
| Archive | Delete the file `vela` |

Your data and configuration stay where they are. Delete the data directory yourself if you no
longer need it.

## Next

- [Get started](getting-started.md): store a first record.
- [Connect an application](integration.md).
