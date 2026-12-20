"""Run a whole cycle even with minutes=0. Replay any failing cycle by seed."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

import durability
import promql


def build(directory):
    output = subprocess.check_output([
        "cargo", "test", "--locked", "--no-run", "--test", "robust_snapshot",
        "--test", "robust_damage", "--message-format=json-render-diagnostics",
    ], cwd="rust", text=True)
    bins = {}
    for line in output.splitlines():
        item = json.loads(line)
        if item.get("executable"):
            bins[item["target"]["name"]] = item["executable"]
    # Cargo can unlink a helper when another gate rebuilds its test target.
    os.environ["SNAPSHOT"] = shutil.copy(bins["robust_snapshot"], directory)
    return shutil.copy(bins["robust_damage"], directory)


def main(seed, minutes, directory):
    if not shutil.which("prometheus"):
        sys.exit("Run nix develop .#bench -c just correctness to include Prometheus")
    damage = build(directory)
    deadline = time.monotonic() + 60 * minutes
    while True:
        print(f"correctness seed={seed}", flush=True)
        try:
            durability.run(seed)
            promql.run(seed)
            subprocess.run([damage, "--nocapture"], check=True, timeout=70,
                           env=dict(os.environ, VELA_DAMAGE_SEED=str(seed),
                                    VELA_DAMAGE_ROUNDS="20"))
        except Exception:
            print(f"FAILED seed={seed}, replay with just correctness {seed} 0",
                  file=sys.stderr)
            raise
        if time.monotonic() >= deadline:
            break
        seed = (seed + 0x9e3779b97f4a7c15) % 2**64


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        main(int(sys.argv[1]) % 2**64, float(sys.argv[2]), tmp)
