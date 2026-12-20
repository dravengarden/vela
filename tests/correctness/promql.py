"""Differential range queries over identical OTLP protobuf bytes."""
import contextlib
from http.client import HTTPConnection
import json
import math
from pathlib import Path
import random
import tempfile
import time
from urllib.parse import urlencode

from common import HOST, RESOURCE, free_port, otlp, query, running, send, server


def fixture(rng, base):
    counters = {}
    gauges, sums = [], []
    for lane in range(rng.randint(3, 7)):
        labels = (("lane", str(lane)), ("zone", str(lane % 2)))
        history = counters[str(lane)] = []
        t, value = base, 0
        while t <= base + 600:
            value = (0 if rng.random() < .15 else value) + rng.randint(1, 30)
            history.append((t, value))
            sums.append(otlp.number_point(t*10**9, (base-1)*10**9, value, labels))
            gauges.append(otlp.number_point(t*10**9, 0, rng.randint(-90, 90), labels))
            t += rng.randint(4, 18) if rng.random() < .9 else rng.randint(45, 80)
    return counters, otlp.metrics_request([(RESOURCE, [
        otlp.metric("depth", "", gauges, False),
        otlp.metric("hits_total", "", sums, True)])])


def counter(history, end, width, op, prom):
    left = end - width
    points = [(t, v) for t, v in history if left < t <= end]
    if not points:
        return None
    # Vela includes the bounded predecessor and uses actual elapsed seconds
    # (docs/query-language.md). The fixture never has a gap longer than 300s.
    if not prom:
        points.insert(0, max(p for p in history if p[0] <= left))
    if len(points) < 2:
        return None
    growth = sum(b-a if b >= a else b for (_, a), (_, b) in zip(points, points[1:]))
    elapsed = points[-1][0] - points[0][0]
    if not prom:
        return growth / elapsed if op == "rate" else growth
    # Prometheus extrapolates both edges, caps long gaps at half a sample
    # interval, and never extrapolates a positive counter below zero.
    spacing = elapsed / (len(points)-1)

    def edge(gap):
        return gap if gap < 1.1 * spacing else spacing / 2

    before = edge(points[0][0] - left)
    if growth:
        before = min(before, elapsed * points[0][1] / growth)
    increase = growth * (elapsed + before + edge(end - points[-1][0])) / elapsed
    return increase / width if op == "rate" else increase


def put(rows, labels, at, value):
    key = (tuple(sorted(labels.items())), at)
    if key in rows:
        raise AssertionError(("duplicate", key))
    rows[key] = float(value)


def compare(expr, actual, expected):
    for key in sorted(actual.keys() | expected.keys()):
        if key not in actual or key not in expected or not math.isclose(
                actual[key], expected[key], rel_tol=1e-9, abs_tol=0):
            raise AssertionError((expr, key, actual.get(key), expected.get(key)))


def check(root, port, expr, steps, stride, model=None):
    doc = query("metrics", "query", "--dir", root / "data", "--expr", expr,
                "--from", str(steps[0]*1000), "--to", str(steps[-1]*1000),
                "--step", f"{stride}s")
    if doc["truncated"] or [s["at_ms"] for s in doc["steps"]] != [t*1000 for t in steps]:
        raise AssertionError((expr, doc["reasons"], "bad steps"))
    vela, prometheus = {}, {}
    for step in doc["steps"]:
        for row in step["rows"]:
            sample, = row["samples"]
            put(vela, row["labels"], step["at_ms"], sample["value"])
    params = urlencode(dict(query=expr, start=steps[0], end=steps[-1], step=stride))
    with contextlib.closing(HTTPConnection(HOST, port, timeout=10)) as conn:
        conn.request("GET", "/api/v1/query_range?" + params)
        reply = json.load(conn.getresponse())
        if reply["status"] != "success":
            raise RuntimeError(reply)
    for row in reply["data"]["result"]:
        for t, value in row["values"]:
            put(prometheus, row["metric"], t*1000, value)
    if model is None:
        compare(expr, vela, prometheus)
        return
    histories, op, width = model
    for prom, rows in [(True, prometheus), (False, vela)]:
        expected = {}
        for lane, history in histories.items():
            for t in steps:
                value = counter(history, t, width, op, prom)
                if value is not None:
                    put(expected, {"lane": lane}, t*1000, value)
        compare(("Prometheus " if prom else "Vela ") + expr, rows, expected)


def run(seed):
    rng = random.Random(seed)
    base = int(time.time()) - 650
    counters, body = fixture(rng, base)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        cfg = root / "prometheus.yml"
        cfg.write_text("global: {}\notlp:\n  translation_strategy: NoTranslation\n")
        port = free_port()
        args = ["prometheus", f"--config.file={cfg}", f"--storage.tsdb.path={root/'tsdb'}",
                f"--web.listen-address={HOST}:{port}", "--web.enable-otlp-receiver",
                "--log.level=error"]
        with running(args, port, "/-/ready"), server(root) as (_, vport):
            for p, prefix in [(vport, ""), (port, "/api/v1/otlp")]:
                with contextlib.closing(HTTPConnection(HOST, p, timeout=10)) as conn:
                    send(conn, prefix + "/v1/metrics", body)
            stride = rng.randint(9, 28)
            steps = range(base+180, base+601, stride)
            # Group on point labels to remove engine-specific OTLP resource
            # and scope labels. Compare the entire resulting label set.
            for op in ["rate", "increase"]:
                width = rng.randint(35, 150)
                expr = f"sum by (lane) ({op}(hits_total[{width}s]))"
                check(root, port, expr, steps, stride, (counters, op, width))
            for _ in range(10):
                agg = rng.choice(["sum", "count", "max", "min", "avg"])
                group = rng.choice(["lane", "zone", "zone,lane"])
                inner = rng.choice(["depth", "hits_total"])
                if rng.choice([True, False]):
                    inner += '{zone="' + str(rng.randrange(2)) + '"}'
                if rng.choice([True, False]):
                    fn = rng.choice(["avg", "min", "max", "sum", "count"])
                    inner = f"{fn}_over_time({inner}[{rng.randint(30, 120)}s])"
                expr = f"{agg} by ({group}) ({inner})"
                if rng.choice([True, False]):
                    expr += f" * {rng.randint(1, 9)}"
                check(root, port, expr, steps, stride)
