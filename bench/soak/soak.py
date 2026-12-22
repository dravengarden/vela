#!/usr/bin/env python3
"""Run `vela serve` and `vela pull` on a store with old data for some minutes.

The other benchmarks measure throughput on fresh stores. What went wrong on a
host that had run for weeks was the cost of doing almost nothing: maintenance
that read the whole store each minute, a journalctl that was started again and
again, series that ended but kept their place, and scrapes that took longer to
deliver than their interval. Each check below fails for a version with that
fault. See README.md.
"""
import argparse
import contextlib
import http.client
import http.server
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

HOST = "127.0.0.1"
STREAMS = 40
SCRAPE_S = 5
STEADY = 3000
# Series that appear with each scrape and are gone with the next one.
CHURN = 100
LATE_S = 20

JOURNAL = '''#!{python} -IS
import sys, time
with open({calls!r}, "a") as f:
    f.write("x")
first = next((int(a[9:]) for a in sys.argv if a.startswith("--cursor=")), 0)
# Something new for every read, as on a busy host.
for i in range(first, int((time.time() - {start}) * 20) + 1):
    t = int(({start} + i / 20) * 1e6)
    print('{{"__CURSOR":"%d","_BOOT_ID":"one","__REALTIME_TIMESTAMP":"%d",'
          '"MESSAGE":"request %d","_SYSTEMD_UNIT":"app.service"}}' % (i, t, i))
'''


def free_port():
    with socket.socket() as s:
        s.bind((HOST, 0))
        return s.getsockname()[1]


class Exporter(http.server.BaseHTTPRequestHandler):
    scrapes = 0

    def do_GET(self):
        n = Exporter.scrapes
        Exporter.scrapes += 1
        lines = ["# TYPE steady gauge", "# TYPE unit_state gauge"]
        lines += [f'steady{{cpu="{i % 64}",idx="{i}"}} {n + i}' for i in range(STEADY)]
        lines += [f'unit_state{{unit="run-{n}-{i}.scope"}} 1' for i in range(CHURN)]
        body = ("\n".join(lines) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def call(port, method, path, body=None):
    with contextlib.closing(http.client.HTTPConnection(HOST, port, timeout=30)) as c:
        c.request(method, path, body, {"Content-Type": "application/json"})
        r = c.getresponse()
        return r.status, r.read()


def serve(vela, root, port):
    """Start the server. Returns it and the seconds until it answers."""
    start = time.monotonic()
    with open(root / "serve.log", "a") as log:
        proc = subprocess.Popen([vela, "serve", "--config", root / "vela.toml"],
                                stdout=log, stderr=log)
    while time.monotonic() < start + 120 and proc.poll() is None:
        with contextlib.suppress(OSError):
            if call(port, "GET", "/healthz")[0] == 200:
                return proc, time.monotonic() - start
        time.sleep(.01)
    proc.kill()
    raise RuntimeError(f"no server: {(root / 'serve.log').read_text()[-500:]}")


def stop(proc):
    proc.terminate()
    try:
        proc.wait(30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def seed(port, segments):
    """Many small sealed segments, as weeks of quiet services leave behind."""
    for n in range(segments):
        now = time.time_ns()
        records = [{
            "timeUnixNano": str(now + i),
            "severityText": "INFO",
            "body": {"stringValue": f"request {n}-{i} {os.urandom(60).hex()}"},
        } for i in range(500)]
        body = json.dumps({"resourceLogs": [{
            "resource": {"attributes": [{
                "key": "service.name", "value": {"stringValue": f"old-{n % STREAMS}"}}]},
            "scopeLogs": [{"logRecords": records}],
        }]})
        status, answer = call(port, "POST", "/v1/logs", body)
        if status != 200 or answer not in (b"{}", b""):
            raise RuntimeError((status, answer[:300]))


def usage(pid):
    # rchar has reads of files, also from the page cache, but not `recvfrom`.
    io = dict(line.split(": ") for line in Path(f"/proc/{pid}/io").read_text().splitlines())
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    cpu = (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
    return {"read": int(io["rchar"]), "written": int(io["wchar"]), "cpu": cpu}


def peak(pid):
    line = next(x for x in Path(f"/proc/{pid}/status").read_text().splitlines()
                if x.startswith("VmHWM"))
    return int(line.split()[1]) * 1024


def inspect(vela, root, command, seconds):
    out = subprocess.run([vela, "metrics", command, "--dir", root / "data",
                          "--from", f"{int(seconds)}s", "--json"],
                         stdout=subprocess.PIPE, timeout=120)
    return out.returncode, json.loads(out.stdout)


def run(args, root):
    port, target = free_port(), http.server.ThreadingHTTPServer((HOST, 0), Exporter)
    threading.Thread(target=target.serve_forever, daemon=True).start()
    minutes = args.minutes
    # Too few for all series of the run, and enough for those that are live. A
    # series is forgotten after the late window, a seal and a sweep.
    churned = int(CHURN * minutes * 60 / SCRAPE_S)
    max_series = STEADY + churned // 2 + 500
    (root / "run").mkdir()
    (root / "vela.toml").write_text(f'''machine = "soak"
[server]
http_listen = "{HOST}:{port}"
unix_socket = "{root}/run/sock"
[storage]
data_dir = "{root}/data"
[signals.logs]
segment_bytes = "64 KiB"
max_bytes_per_stream = "64 MiB"
[signals.metrics]
[signals.metrics.raw]
max_series = {max_series}
late_window_ms = {LATE_S * 1000}
''')
    calls = root / "calls"
    calls.touch()
    journal = root / "journalctl"
    journal.write_text(JOURNAL.format(python=sys.executable, calls=str(calls), start=time.time()))
    journal.chmod(0o700)
    (root / "pull.toml").write_text(f'''source = "soak"
socket = "{root}/run/sock"
state_dir = "{root}/state"
journalctl = "{journal}"
pull_unit = "pull.service"
serve_unit = "serve.service"
[[prometheus]]
id = "busy"
url = "http://{HOST}:{target.server_port}/metrics"
interval_ms = {SCRAPE_S * 1000}
timeout_ms = 4000
''')
    server, _ = serve(args.vela, root, port)
    pull = None
    try:
        seed(port, args.segments)
        store = sum(f.stat().st_size for f in (root / "data").rglob("*") if f.is_file())
        with open(root / "pull.log", "w") as log:
            pull = subprocess.Popen([args.vela, "pull", "--config", root / "pull.toml"],
                                    stdout=log, stderr=log)
        # Let compression of the seed and the first scrape finish.
        time.sleep(args.settle)
        before, first, spawned = usage(server.pid), Exporter.scrapes, calls.stat().st_size
        start = time.monotonic()
        time.sleep(minutes * 60)
        elapsed = time.monotonic() - start
        after, last, spawned = usage(server.pid), Exporter.scrapes, calls.stat().st_size - spawned
        stats = json.loads(call(port, "GET", "/stats")[1])
        memory = peak(server.pid)
        time.sleep(2)
        code, cardinality = inspect(args.vela, root, "cardinality", elapsed)
        _, gaps = inspect(args.vela, root, "gaps", elapsed)
        stop(pull)
        stop(server)
        server, restart = serve(args.vela, root, port)
    finally:
        for proc in filter(None, [pull, server]):
            if proc.poll() is None:
                stop(proc)
        target.shutdown()
    per_minute = {k: (after[k] - before[k]) * 60 / elapsed for k in after}
    lost = {}
    for gap in gaps.get("results", []):
        lost[gap["cause"]] = lost.get(gap["cause"], 0) + gap["count"]
    limits = [
        ("scrapes", (last - first) / (elapsed / SCRAPE_S), ">=", .9,
         "scrapes done, of those due"),
        ("series_refused", lost.get("raw series limit", 0), "<=", 0,
         "samples refused for series that ended"),
        ("journal_reads", spawned * 60 / elapsed, "<=", 20, "journalctl processes per minute"),
        ("read_of_store", per_minute["read"] / store, "<=", .5,
         "bytes that the server reads from files per minute, of the size of the store"),
        ("server_cpu", per_minute["cpu"] / 60, "<=", .1, "cores"),
        ("restart", restart, "<=", 2, "seconds until a restarted server answers"),
        ("inspection", code, "<=", 3, "exit code of `vela metrics cardinality`; 2 is a refusal"),
    ]
    checks = {}
    for name, value, op, limit, unit in limits:
        ok = value >= limit if op == ">=" else value <= limit
        if name == "inspection":
            ok = value in (0, 3)
        checks[name] = {"value": round(value, 3), "limit": f"{op} {limit}", "ok": ok, "unit": unit}
    return {
        "ok": all(c["ok"] for c in checks.values()),
        "checks": checks,
        "store_bytes": store,
        "peak_memory_bytes": memory,
        "per_minute": {k: round(v, 3) for k, v in per_minute.items()},
        "series": {"seen": sum(r["series"] for r in cardinality.get("results", [])),
                   "max_series": max_series},
        "gaps": lost,
        "metrics_dropped": stats.get("ingest", stats).get("metrics_dropped"),
        "pull_errors": (root / "pull.log").read_text()[-500:],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--vela", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--minutes", type=float, default=10)
    parser.add_argument("--segments", type=int, default=800)
    parser.add_argument("--settle", type=float, default=90)
    args = parser.parse_args()
    if args.minutes < 10:
        # Series that ended keep their place until a seal and a sweep, which
        # take some minutes. The limit has to be above those that wait.
        parser.error("--minutes must be at least 10")
    args.vela = args.vela.resolve()
    args.scratch.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="vela-soak-", dir=args.scratch.resolve()))
    try:
        result = run(args, root)
    finally:
        shutil.rmtree(root)
    print(json.dumps(result, indent=2))
    failed = [name for name, check in result["checks"].items() if not check["ok"]]
    if failed:
        sys.exit(f"soak checks failed: {', '.join(failed)}")


if __name__ == "__main__":
    main()
