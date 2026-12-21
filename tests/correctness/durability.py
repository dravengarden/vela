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


DAY = 86400 * 10**9


def labels(i):
    return (("lane", str(i % 7)),)


def batch(signal, ids, ts):
    if signal == "logs":
        rows = [otlp.log_record(ts, "info", str(i), labels(i)) for i in ids]
        return otlp.logs_request([(RESOURCE, rows)])
    if signal == "traces":
        rows = [otlp.span(i.to_bytes(16), i.to_bytes(8), b"", "probe", 1, ts, ts+1, labels(i))
                for i in ids]
        return otlp.traces_request([(RESOURCE, rows)])
    # A closed partition exercises sealing and merging even on short runs.
    points = [otlp.number_point(ts - DAY + i, 0, i, labels(i)) for i in ids]
    return otlp.metrics_request([(RESOURCE, [otlp.metric("ticket", "", points, False)])])


def ingest(port, signal, start, sent, confirmed, ready, stop):
    conn = HTTPConnection(HOST, port, timeout=10)
    try:
        for n in range(start, start+4096, 32):
            ids = range(n, n+32)
            ts = time.time_ns()
            body = batch(signal, ids, ts)
            if stop.is_set():
                return
            sent.update(dict.fromkeys(ids, ts))
            send(conn, "/v1/" + signal, body)
            confirmed.update(ids)
            ready.set()
            stop.wait(.003)
    except (ConnectionError, IncompleteRead):
        if not stop.is_set():
            raise
    finally:
        conn.close()


def crc_table():
    table = []
    for crc in range(256):
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 if crc & 1 else 0)
        table.append(crc)
    return table


CRC = crc_table()


def torn_tail(raw):
    # Independent WAL2 framing check (req-p2b001). SIGKILL can split an
    # unacknowledged write, even with per-batch sync. Never infer that from
    # the reader's own coverage report.
    generation, _ = json.loads((raw / "CURRENT").read_bytes())
    manifest = json.loads((raw / f"manifest-{generation}").read_bytes())
    active = manifest.get("active_wal")
    if not active:
        return False
    with (raw / f"wal2-{active['file']}").open("rb") as wal:
        wal.seek(36)
        while any(header := wal.read(9)):
            size = int.from_bytes(header[:4], "little")
            if not 0 < size <= 32 << 20:
                return True
            body = wal.read(size)
            crc = 0xFFFFFFFF
            for byte in header[:5] + body:
                crc = (crc >> 8) ^ CRC[(crc ^ byte) & 255]
            if len(body) != size or crc ^ 0xFFFFFFFF != int.from_bytes(header[5:], "little"):
                return True
    return False


def coverage(doc, signal, sync, losses):
    reasons = sorted(losses) if signal == "metrics" else []
    expected = ("partial" if reasons else "complete", reasons)
    if sync == "0s" and (doc["coverage"], sorted(doc.get("reasons", []))) != expected:
        raise AssertionError((signal, doc["coverage"], doc.get("reasons")))


def verify(root, signal, sent, confirmed, sync, losses):
    if signal == "metrics":
        subprocess.run([os.environ["SNAPSHOT"], "--ignored", "--exact", "snapshot"],
                       env=dict(os.environ, VELA_SNAPSHOT=str(root)), check=True,
                       stdout=subprocess.DEVNULL, timeout=30)
        doc = json.loads((root / "snapshot.json").read_text())
        coverage(doc, signal, sync, losses)
        ids = doc["ids"]
        # run.py copies both Cargo helpers into the same private directory.
        helper, = Path(os.environ["SNAPSHOT"]).parent.glob("robust_damage-*")
        subprocess.run([helper, "--ignored", "--exact", "metric_receipts"],
                       env=dict(os.environ, VELA_SNAPSHOT=str(root)), check=True,
                       stdout=subprocess.DEVNULL, timeout=30)
        doc = json.loads((root / "receipts.json").read_text())
        if Counter(ids) != Counter(row[-1] for row in doc["records"]):
            raise AssertionError("inconsistent raw snapshots")
        for ts, service, attrs, i in doc["records"]:
            if (ts, service, attrs) != (sent[i] - DAY + int(i), "probe", dict(labels(int(i)))):
                raise AssertionError(("metric receipt", ts, service, attrs, i))
    else:
        doc = query("query", "--dir", root / "data" / signal / "probe",
                    "--limit", "50000", "--max-bytes", "67108864")
        if doc["truncated"]:
            raise RuntimeError("unexpected truncation")
        ids = [int(r["msg"]) if signal == "logs" else int(r["trace_id"], 16)
               for r in doc["records"]]
        for i, row in zip(ids, doc["records"], strict=True):
            fields = row["fields"]
            observed = row["ts_ms"], row["service"], fields["lane"], row["msg"]
            expected = sent[i] // 10**6, "probe", str(i % 7), str(i) if signal == "logs" else "probe"
            if observed != expected:
                raise AssertionError((signal, observed, expected))
            if signal == "traces":
                span = fields["otel.span"]
                times = span["start_unix_nano"], span["end_unix_nano"]
                if times != (str(sent[i]), str(sent[i]+1)) or fields["span_id"] != f"{i:016x}":
                    raise AssertionError(("span receipt", i, fields))
    coverage(doc, signal, sync, losses)
    counts = Counter(ids)
    missing = confirmed - counts.keys()
    extra = counts.keys() - sent.keys()
    duplicates = [i for i, n in counts.items() if n != 1]
    if missing or extra or duplicates:
        raise AssertionError((signal, doc["coverage"], doc.get("reasons"),
                              "missing", sorted(missing)[:5], "unsent", sorted(extra)[:5],
                              "duplicates", duplicates[:5]))


def interrupt_compaction(root, delay):
    # Opening a WAL can take longer than sealing it. Start the timer at the
    # first block write so even a slow debug build reaches compaction.
    raw = root / "data/raw-metrics-v1"
    existing = set(raw.glob("*block-*"))
    args = [VELA, "maintain", "--force-compact", "--config", root / "vela.toml",
            "--data-dir", root / "data"]
    with subprocess.Popen(args, stdout=subprocess.DEVNULL) as proc:
        try:
            started = False
            deadline = time.monotonic() + 10
            while proc.poll() is None:
                if set(raw.glob("*block-*")) - existing:
                    started = True
                    if delay:
                        time.sleep(delay)
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError("no metric compaction")

        finally:
            proc.kill()
            code = proc.wait(timeout=10)
            if code not in (0, -9):
                raise RuntimeError("compaction failed")
    return int(started and code == -9)


def run(seed):
    rng = random.Random(seed)
    killed = 0
    for sync in ("0s", "1s"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            signals = {s: ({}, set()) for s in ("logs", "traces", "metrics")}
            losses = set()
            raw = root / "data/raw-metrics-v1"
            for turn in range(3):
                previous = len(signals["metrics"][0])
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
                if sync == "0s" and torn_tail(raw):
                    sent, confirmed = signals["metrics"]
                    if all(i in confirmed for i in list(sent)[previous:]):
                        raise AssertionError("torn acknowledged WAL")
                    losses.add("power_loss_gap")
                # Cold reads must work before owner recovery touches any file.
                for signal, ledger in signals.items():
                    verify(root, signal, *ledger, sync, losses)
                if turn == 1:
                    killed += interrupt_compaction(root, rng.uniform(0, .008) if killed else 0)
                    verify(root, "metrics", *signals["metrics"], sync, losses)
                # SIGKILL preserves the page cache even under grouped sync.
                # req-b20005: interrupted publication leaves a marker that
                # must become a specific durable loss on owner recovery.
                if (raw / "UNCERTAIN").exists():
                    losses.add("uncertain OTLP loss on recovery")
                with server(root, sync):
                    for signal, ledger in signals.items():
                        verify(root, signal, *ledger, sync, losses)
    if not killed:
        raise AssertionError("no compaction killed after block creation")
    print(f"seed={seed} compactions killed={killed}", flush=True)
