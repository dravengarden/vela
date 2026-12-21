{
  description = "Vela: local OpenTelemetry storage and diagnosis with explicit evidence coverage";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
  inputs.rust-overlay = {
    url = "github:oxalica/rust-overlay";
    inputs.nixpkgs.follows = "nixpkgs";
  };

  inputs.vasco = {
    url = "github:dravengarden/vasco/1c3727c0721578099e39f46f79cfad4b7bfc17d7";
    inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
      vasco,
    }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs {
        inherit system;
        overlays = [ rust-overlay.overlays.default ];
      };
      lib = pkgs.lib;
      rustToolchain = pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
      # Release builds additionally need the aarch64 musl standard library.
      rustReleaseToolchain = rustToolchain.override {
        targets = [
          "x86_64-unknown-linux-musl"
          "aarch64-unknown-linux-musl"
        ];
      };
      # One lockstep version for every package; the Rust workspace is the
      # source of truth and scripts/release-version checks the other manifests.
      velaVersion = (builtins.fromTOML (builtins.readFile ./rust/Cargo.toml)).workspace.package.version;
      # Release binaries must not embed sandbox build or vendored-crate paths.
      releaseRustFlags = "-C target-feature=+crt-static --remap-path-prefix=/build/source=/source/vela --remap-path-prefix=/build/cargo-vendor-dir=/source/deps";
      velaFor = platformPkgs: extra: velaWith rustToolchain platformPkgs extra;
      velaWith =
        toolchain: platformPkgs: extra:
        (platformPkgs.makeRustPlatform {
          cargo = toolchain;
          rustc = toolchain;
        }).buildRustPackage
          (
            extra
            // {
              pname = "vela";
              version = velaVersion;
              src = ./.;
              cargoRoot = "rust";
              buildAndTestSubdir = "rust";
              cargoLock.lockFile = ./rust/Cargo.lock;
              cargoBuildFlags = [
                "-p"
                "vela-observability"
              ];
              nativeBuildInputs = [ pkgs.pkg-config ];
              meta = {
                description = "Local OpenTelemetry storage and diagnosis";
                mainProgram = "vela";
                platforms = pkgs.lib.platforms.linux;
              };
            }
          );
      # Keep the profile's compatibility name without building a second CLI.
      vela = pkgs.runCommand "vela-${velaVersion}" {
        meta = vela-static.meta;
      } ''
        mkdir -p "$out/bin"
        ln -s ${vela-static}/bin/vela "$out/bin/vela"
        ln -s vela "$out/bin/clio"
      '';
      vela-static = velaFor pkgs.pkgsCross.musl64 {
        doCheck = false;
        CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_RUSTFLAGS = releaseRustFlags;
      };
      # In-process Logger API gates need a Rust caller. Link that caller
      # with the same musl target, allocator and memory routines as the CLI.
      logger-bench = vela-static.overrideAttrs (old: {
        cargoBuildFlags = old.cargoBuildFlags ++ [ "--example" "bench" ];
        installPhase = ''
          install -Dm755 target/x86_64-unknown-linux-musl/release/examples/bench "$out/bin/bench"
        '';
      });
      vela-static-aarch64 = velaWith rustReleaseToolchain pkgs.pkgsCross.aarch64-multiplatform-musl {
        doCheck = false;
        CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_RUSTFLAGS = releaseRustFlags;
      };

      # GitHub Release archive: vela-VERSION-TRIPLE.tar.gz with a byte-stable
      # tar layout plus its SHA-256 file. packaging/release-matrix.json lists
      # the complete expected artifact set.
      releaseBundle =
        triple: static:
        pkgs.runCommand "vela-${velaVersion}-${triple}"
          {
            version = velaVersion;
            nativeBuildInputs = [
              pkgs.coreutils
              pkgs.gnutar
              pkgs.gzip
            ];
          }
          ''
            archive_root=vela-${velaVersion}-${triple}
            mkdir -p "$out" "$archive_root"
            install -m 0755 ${static}/bin/vela "$archive_root/vela"
            install -m 0644 ${./LICENSE} "$archive_root/LICENSE"
            install -m 0644 ${./README.md} "$archive_root/README.md"
            tar --sort=name --mtime='@1' --owner=0 --group=0 --numeric-owner \
              --format=ustar -cf - "$archive_root" | gzip -9n >"$out/$archive_root.tar.gz"
            (cd "$out" && sha256sum "$archive_root.tar.gz" >"$archive_root.tar.gz.sha256")
          '';
      release = releaseBundle "x86_64-unknown-linux-musl" vela-static;
      release-aarch64 = releaseBundle "aarch64-unknown-linux-musl" vela-static-aarch64;
      releaseCheck =
        name: bundle: triple: elfMachine: runner:
        pkgs.runCommand name
          {
            nativeBuildInputs = [
              pkgs.binutils
              pkgs.coreutils
              pkgs.findutils
              pkgs.gnugrep
              pkgs.gnutar
              pkgs.gzip
              pkgs.python3
            ]
            ++ lib.optional (runner != "") pkgs.qemu;
          }
          ''
            # No sandbox directory passes Vela's ancestor checks; CI and
            # `just release-verify` run the write smoke test outside it.
            export VELA_ACCEPTANCE_SKIP_WRITE=1
            sh ${./tests/package}/run-acceptance.sh ${bundle} ${velaVersion} ${triple} '${elfMachine}' ${runner}
            touch "$out"
          '';
    in
    {
      packages.${system} = {
        default = vela;
        clio = vela;
        inherit logger-bench;
        inherit
          vela
          vela-static
          vela-static-aarch64
          release
          release-aarch64
          ;
      };
      checks.${system} = {
        workspace = velaFor pkgs { cargoTestFlags = [ "--workspace" ]; };
        release =
          releaseCheck "vela-release-check" release "x86_64-unknown-linux-musl"
            "Advanced Micro Devices X86-64"
            "";
        release-aarch64 =
          releaseCheck "vela-release-check-aarch64" release-aarch64 "aarch64-unknown-linux-musl" "AArch64"
            "${pkgs.qemu}/bin/qemu-aarch64";
      };
      apps.${system}.default = {
        type = "app";
        program = "${vela}/bin/vela";
        meta.mainProgram = "vela";
      };
      # Native storage and golden-file CI needs only the pinned Rust tools.
      devShells.aarch64-linux.default =
        let
          arm = import nixpkgs {
            system = "aarch64-linux";
            overlays = [ rust-overlay.overlays.default ];
          };
        in
        arm.mkShell {
          packages = [
            (arm.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml)
            arm.pkg-config
          ];
        };
      devShells.${system} = rec {
        default = pkgs.mkShell {
          packages = [
            rustToolchain
            pkgs.go
            pkgs.nodejs_22
            pkgs.typescript
            vasco.packages.${system}.default
            pkgs.just
            pkgs.jq
            pkgs.nixfmt
            pkgs.pkg-config
            # Release and CI tooling (scripts/, tests/, .github/).
            pkgs.cargo-deny
            pkgs.shellcheck
            pkgs.actionlint
            pkgs.uv
            pkgs.binutils
            pkgs.file
            pkgs.unzip
            (pkgs.python3.withPackages (ps: [
              ps.build
              ps.hatchling
              ps.setuptools
              ps.wheel
              ps.twine
              # Documentation site (scripts/build-site).
              ps.markdown-it-py
              ps.pygments
            ]))
          ];
        };
        # Heavy SOTA comparison baselines for `just bench-sota` (bench/sota/),
        # kept out of the default shell so everyday checks do not fetch them.
        bench = pkgs.mkShell {
          inputsFrom = [ default ];
          packages = [
            pkgs.victorialogs
            pkgs.victoriatraces
            pkgs.victoriametrics
            pkgs.clickhouse
            pkgs.prometheus
            pkgs.zstd
            pkgs.util-linux
          ];
        };
      };
      formatter.${system} = pkgs.nixfmt;
    };
}
