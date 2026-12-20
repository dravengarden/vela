"""Crash a live owner and compare recovered records against HTTP receipts."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection, IncompleteRead
import json
import os
from pathlib import Path
import random
import subprocess
import tempfile
import threading
import time

from common import HOST, RESOURCE, VELA, otlp, query, send, server


def batch(signal, ids, ts):
    if signal == "logs":
        rows = [otlp.log_record(ts, "info", str(i), ()) for i in ids]
        return otlp.logs_request([(RESOURCE, rows)])
    if signal == "traces":
        rows = [otlp.span(i.to_bytes(16), i.to_bytes(8), b"", "probe", 1, ts, ts+1, ())
                for i in ids]
        return otlp.traces_request([(RESOURCE, rows)])
    # A closed partition exercises sealing and merging even on short runs.
    points = [otlp.number_point(ts - 86400 * 10**9 + i, 0, i, ()) for i in ids]
    return otlp.metrics_request([(RESOURCE, [otlp.metric("ticket", "", points, False)])])


def ingest(port, signal, start, sent, confirmed, ready, stop):
    conn = HTTPConnection(HOST, port, timeout=10)
    try:
        for n in range(start, start+4096, 32):
            ids = range(n, n+32)
            body = batch(signal, ids, time.time_ns())
            if stop.is_set():
                return
            sent.update(ids)
            send(conn, "/v1/" + signal, body)
            confirmed.update(ids)
            ready.set()
            stop.wait(.003)
    except (ConnectionError, IncompleteRead):
        if not stop.is_set():
            raise
    finally:
        conn.close()


def verify(root, signal, sent, confirmed):
    if signal == "metrics":
        subprocess.run([os.environ["SNAPSHOT"], "--ignored", "--exact", "snapshot"],
                       env=dict(os.environ, VELA_SNAPSHOT=str(root)), check=True,
                       stdout=subprocess.DEVNULL, timeout=30)
        doc = json.loads((root / "snapshot.json").read_text())
        ids = doc["ids"]
    else:
        doc = query("query", "--dir", root / "data" / signal / "probe",
                    "--limit", "50000", "--max-bytes", "67108864")
        if doc["truncated"]:
            raise RuntimeError("unexpected truncation")
        ids = [int(r["msg"]) if signal == "logs" else int(r["trace_id"], 16)
               for r in doc["records"]]
    counts = Counter(ids)
    missing = confirmed - counts.keys()
    extra = counts.keys() - sent
    duplicates = [i for i, n in counts.items() if n != 1]
    if missing or extra or duplicates:
        raise AssertionError((signal, doc["coverage"], doc.get("reasons"),
                              "missing", sorted(missing)[:5], "unsent", sorted(extra)[:5],
                              "duplicates", duplicates[:5]))


def interrupt_compaction(root, rng):
    # Opening a WAL can take longer than sealing it. Start the timer at the
    # first block write so even a slow debug build reaches compaction.
    raw = root / "data/raw-metrics-v1"
    existing = set(raw.glob("*block-*"))
    args = [VELA, "maintain", "--force-compact", "--config", root / "vela.toml",
            "--data-dir", root / "data"]
    with subprocess.Popen(args, stdout=subprocess.DEVNULL) as proc:
        try:
            deadline = time.monotonic() + 10
            while proc.poll() is None:
                if set(raw.glob("*block-*")) - existing:
                    time.sleep(rng.uniform(0, .008))
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError("no metric compaction")
                time.sleep(.0005)
        finally:
            proc.kill()
            if proc.wait(timeout=10) not in (0, -9):
                raise RuntimeError("compaction failed")


def run(seed):
    rng = random.Random(seed)
    for sync in ("0s", "1s"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            signals = {s: (set(), set()) for s in ("logs", "traces", "metrics")}
            for turn in range(3):
                with server(root, sync) as (proc, port), ThreadPoolExecutor(3) as pool:
                    stop = threading.Event()
                    ready = [threading.Event() for _ in signals]
                    jobs = [pool.submit(ingest, port, s, 1 + (turn*3+j)*4096,
                                        *signals[s], ready[j], stop)
                            for j, s in enumerate(signals)]
                    try:
                        for job, event in zip(jobs, ready):
                            if not event.wait(10):
                                job.result(timeout=1)
                                raise TimeoutError("no receipt")
                        if turn == 2:
                            # Wait for rotation before sampling the sealing interval.
                            logs = root / "data/logs/probe"
                            before = set(logs.glob("seg-*.col"))
                            end = time.monotonic() + 5
                            while not (set(logs.glob("seg-*.col")) - before
                                       or list(logs.glob("seg-*.col.tmp"))):
                                if time.monotonic() >= end:
                                    raise TimeoutError("no rotation")
                                time.sleep(.001)
                            time.sleep(rng.uniform(0, .006))
                        else:
                            time.sleep(rng.uniform(.001, .12))
                    finally:
                        stop.set()
                        proc.kill()
                    for job in jobs:
                        job.result()
                    if proc.wait(timeout=10) != -9:
                        raise RuntimeError("server exited before SIGKILL")
                if turn == 1:
                    verify(root, "metrics", *signals["metrics"])
                    interrupt_compaction(root, rng)
                # SIGKILL preserves the page cache even under grouped sync.
                with server(root, sync):
                    for signal, ledger in signals.items():
                        verify(root, signal, *ledger)
