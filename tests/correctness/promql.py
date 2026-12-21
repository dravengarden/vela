"""Differential range queries over identical OTLP protobuf bytes."""
import contextlib
from http.client import HTTPConnection
import json
import math
from pathlib import Path
import random
import subprocess
import tempfile
import time
from urllib.parse import urlencode

from common import HOST, VELA, RESOURCE, free_port, query, running, send, server
import metrics_otlp as otlp


NS = 10**9
HOUR = 3600
SINGLE = 'depth{lane="0"}'


def fixture(rng, base):
    # Four hours straddle midnight even if maintenance merges closed days.
    # The dense lane spans multiple 4096-sample pages. Other lanes have gaps.
    histories = {}
    metrics = [{} for _ in range(5)]
    late = {}

    def add(batch, name, t, value, labels=()):
        start = (base-1)*10**9 if name == "hits_total" else 0
        batch.setdefault(name, []).append(otlp.number_point(t*10**9, start, value, labels))

    for lane in range(rng.randint(3, 6)):
        labels = (("lane", str(lane)), ("zone", str(lane % 2)))
        history = histories[str(lane)] = []
        t, value = base, 0
        while t < base+4*HOUR+600:
            value = (0 if rng.random() < .08 else value) + rng.randint(1, 30)
            history.append((t, value))
            batch = metrics[(t-base)//HOUR]
            if t == base+4*HOUR-60 and lane == 0:
                # This sample arrives after later timestamps, before sealing.
                batch = late
            add(batch, "hits_total", t, float(value), labels)
            add(batch, "depth", t, rng.randint(-90, 90)+lane/8, labels)
            t += 1 if lane == 0 else (rng.randint(4, 18) if rng.random() < .9
                                      else rng.randint(45, 80))
    for offset in range(0, 4*HOUR+600, 60):
        batch = metrics[offset//HOUR]
        add(batch, "nonfinite", base+offset, math.nan if offset % 120 else 1)
        # Classic cumulative buckets, not native histogram points.
        n = 1 + offset//60
        for le, count in [("1", n), ("2", 4*n), ("+Inf", 5*n)]:
            add(batch, "latency_bucket", base+offset, count, [("le", le)])

    boundary = base + 4*HOUR
    shared_batch = {}
    for i in range(190):
        t = boundary - 1300 + 10*i
        batch = shared_batch if t < boundary else metrics[4]

        def point(name, value, attrs=(), start=0):
            batch.setdefault(name, []).append(otlp.number_point(t*NS, start*NS, value, attrs))

        for lane in range(5):
            attrs = [("lane", str(lane))]
            if lane % 2:
                attrs.append(("tag", r'a"b\c'))
            point("signed", (lane+1)*(i-100), attrs)
            point("linear_total", (lane+1)*(i+1), attrs, base)
        # The first sample after restart has both a new start and a drop.
        point("restart_total", i % 17 + 1, start=t - (i % 17)*10 - 1)
        # No numeric drop: Vela also recognizes a reset from start_ns alone.
        point("epoch_total", i+1, start=t - (i % 17)*10 - 1)
        point("wide", 2**53+i)
        point("pulse", None if i % 5 == 0 else i)
        point("increments", i % 7 + 1, start=t-10)
        for name in ("explicit", "exponential"):
            batch.setdefault(name, []).append(otlp.histogram(t*NS, base*NS, i+1, name == "exponential"))
        if t != boundary-30:
            point("patch", i)
    # The late point fills a hole in a sealed series. Repeat a sealed
    # timestamp identically too (Prometheus rejects conflicting duplicates).
    for offset in (-30, -20):
        metrics[4]["patch"].append(otlp.number_point((boundary+offset)*NS, 0, 130+offset//10))

    def encode(batch):
        kinds = {"explicit": 9, "exponential": 10, "increments": 7}
        return otlp.request(RESOURCE, [
            otlp.metric(name, points, kinds.get(name, 7 if name.endswith("_total") else 5),
                        delta=name == "increments")
            for name, points in batch.items()])

    return histories, [encode(m) for m in [*metrics[:4], shared_batch, late]], encode(metrics[4])


def counter(history, end, width, op, prom):
    left = end - width
    points = [(t, v) for t, v in history if left < t <= end]
    if not points:
        return None
    # Vela includes the bounded predecessor and uses actual elapsed seconds
    # (specs/domains/metric-plans.md req-p2e002). The fixture never has a gap longer than 300s.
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
        if key in actual and key in expected:
            if math.isnan(actual[key]) and math.isnan(expected[key]):
                continue
            # A quantile between values of opposite signs can cancel to almost
            # nothing. What is left is the rounding of inputs below 1000.
            slack = 1e-12 if expr.startswith("quantile(") else 0
            # Rate extrapolation, interpolation, variance and averaging
            # evaluate the same expressions in different floating orders.
            # Integer inputs, label projections and counts must match exactly.
            rounded = any(op in expr for op in ("rate(", "increase(", "quantile(", "avg",
                                                 "stddev_over_time(", "deriv(", "delta("))
            if math.isclose(actual[key], expected[key],
                            rel_tol=16*math.ulp(1.) if rounded else 0, abs_tol=slack):
                continue
        raise AssertionError((expr, key, actual.get(key), expected.get(key)))


def check(root, port, expr, steps, stride, model=None, reference=None):
    doc = query("metrics", "query", "--dir", root / "data", "--expr", expr,
                "--from", str(steps[0]*1000), "--to", str(steps[-1]*1000),
                "--step", f"{stride}s")
    # Push silence cannot prove absence (specs/domains/metric-plans.md).
    # An empty rollup can therefore carry unverified coverage. Still compare
    # every step, including the absence of any corresponding Prometheus row.
    silence = (doc["coverage"] == "unverified"
               and set(doc["reasons"]) == {"absence_unverified", "push_silence"}
               and any(not s["rows"] for s in doc["steps"]))
    if doc["coverage"] != "complete" and not silence:
        raise AssertionError((expr, doc["coverage"], doc["reasons"]))
    if doc["truncated"] or [s["at_ms"] for s in doc["steps"]] != [t*1000 for t in steps]:
        raise AssertionError((expr, doc["reasons"], "bad steps"))
    vela, prometheus = {}, {}
    for step in doc["steps"]:
        for row in step["rows"]:
            sample, = row["samples"]
            value = sample["value"]
            # serde_json encodes non-finite floats as null. Only this fixture
            # emits NaNs and none of its expressions can produce infinity.
            if value is None and "nonfinite" in expr:
                value = math.nan
            labels = row["labels"]
            if expr == SINGLE:
                # Prometheus NoTranslation maps service.name to job and
                # omits the fixture scope. Verify it before projection.
                if (labels.pop("__scope__"), labels.pop("__version__")) != ("correctness", "1"):
                    raise AssertionError("wrong OTLP scope")
                labels["job"] = labels.pop("__service__")
            put(vela, labels, step["at_ms"], value)
    params = urlencode(dict(query=reference or expr, start=steps[0], end=steps[-1], step=stride))
    with contextlib.closing(HTTPConnection(HOST, port, timeout=10)) as conn:
        conn.request("GET", "/api/v1/query_range?" + params)
        reply = json.load(conn.getresponse())
        if reply["status"] != "success":
            raise RuntimeError(reply)
    for row in reply["data"]["result"]:
        for t, value in row["values"]:
            put(prometheus, row["metric"], t*1000, value)
    if expr == "absent_over_time(pulse[5s])":
        # req-p2e003: push silence is not evidence of verified absence.
        expected = {((), t*1000): 1. for t in steps if t % 50 == steps[0] % 50}
        compare(expr, prometheus, expected)
        if vela or not silence or any(
                (step["quality"]["coverage"] == "unverified") != (((), step["at_ms"]) in expected)
                for step in doc["steps"]):
            raise AssertionError((expr, doc["coverage"], doc["reasons"], vela))
        return doc["steps"]
    if reference and not prometheus:
        raise AssertionError((reference, "missing reference"))
    if model is None:
        if expr == SINGLE and len(vela) != len(steps):
            raise AssertionError((expr, "missing dense samples"))
        if "nonfinite" in expr and not any(map(math.isnan, vela.values())):
            raise AssertionError((expr, "no NaNs"))
        if "histogram_quantile" in expr and not vela:
            raise AssertionError((expr, "no quantiles"))
        compare(expr, vela, prometheus)
        return doc["steps"]
    histories, op, width = model
    for prom, rows in [(True, prometheus), (False, vela)]:
        expected = {}
        for lane, history in histories.items():
            for t in steps:
                value = counter(history, t, width, op, prom)
                if value is not None:
                    put(expected, {"lane": lane}, t*1000, value)
        compare(("Prometheus " if prom else "Vela ") + expr, rows, expected)
    return doc["steps"]


def cases(rng, counters):
    # Project resource and instrumentation metadata onto common OTLP point
    # labels. Prometheus maps service to job, Vela retains resource.service.name.
    # No point labels are discarded by the comparison itself.
    vector = "sum by (lane, zone) (depth)"
    one = 'sum by (lane, zone) (depth{lane="0"})'
    other = 'sum by (lane, zone) (depth{zone="1"})'
    threshold = rng.randint(-30, 30)
    k = rng.randint(1, 2)
    for expr in [
        one, f"sum without (zone) ({vector})",
        f"topk({k}, {vector})", f"bottomk({k}, {vector})",
        f"quantile(0.7, {vector})", f"{vector} > {threshold}",
        f"{vector} <= bool {threshold}", f"{vector} and {other}",
        f"{one} or {other}", f"{vector} unless {other}",
        f"sum by (zone) (depth offset {rng.randint(1, 5)}m)",
        # Both engines align subquery steps to the epoch.
        f"max_over_time(({vector})[4m:20s])", "sum(nonfinite)",
        "histogram_quantile(0.6, sum by (le) (latency_bucket))",
    ]:
        yield expr, None
    for op in ["rate", "increase"]:
        width = rng.randint(35, 150)
        yield f"sum by (lane) ({op}(hits_total[{width}s]))", (counters, op, width)
    yield "sum by (lane) (rate(hits_total[1h]))", (counters, "rate", HOUR)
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
        yield expr, None


def shared(root, port, boundary, end):
    # specs/domains/metric-plans.md req-p2e002. A linear counter on this
    # regular grid gives identical extrapolated and observed increments.
    # For resets include Vela's predecessor in the Prometheus window.
    # Gauge delta uses five observed intervals, Prometheus extrapolates six.
    pairs = [
        # A numeric drop at exactly the same instants supplies Prometheus
        # with the reset signal that its float samples lack (req-p2e002).
        ("sum(resets(epoch_total[60s]))", "sum(resets(restart_total[61s]))"),
        ("sum by (lane) (resets(restart_total[60s]))", "sum by (lane) (resets(restart_total[61s]))"),
        ("sum by (lane) (delta(signed[60s]))", "sum by (lane) (delta(signed[60s])) * 5 / 6"),
        # req-p2e002: integer differences precede float conversion. A
        # translation by a constant preserves idelta and keeps the Prometheus
        # input exact. Converting wide to doubles first would give 0 or 2.
        ("sum(idelta(wide[60s]))", 'sum(idelta(signed{lane="0"}[60s]))'),
        ("sum(histogram_quantile(0.6, explicit))",
         "histogram_quantile(0.6, sum by (le) (explicit_bucket))"),
        ("sum(histogram_count(explicit))", "sum(explicit_count)"),
        # specs/domains/metrics.md req-b20004: Vela retains deltas. The receiver accumulates them.
        ("sum(increments)", "sum(idelta(increments[20s]))"),
    ]
    # Include the predecessor at -60s and undo just the 1s extrapolation.
    # At a reset, adding the first value (1) yields one more observed step.
    pairs.extend([
        ("sum(rate(restart_total[60s]))", "sum(rate(restart_total[61s]))"),
        ("sum(increase(restart_total[60s]))", "sum(increase(restart_total[61s])) * 60 / 61"),
    ])
    for op in ("rate", "increase"):
        pairs.append((f"sum by (lane) ({op}(linear_total[60s]))", None))
    for op in ("changes", "idelta", "deriv", "last_over_time", "present_over_time", "stddev_over_time"):
        pairs.append((f"sum by (lane) ({op}(signed[60s]))", None))
    for expr in [
        'sum by (tag) (signed{lane!="2"})', r'sum by (lane) (signed{tag="a\"b\\c"})',
        'sum by (lane) (signed{lane=~"1|3"})', 'sum by (lane) (signed{lane!~"[02]"})',
        "sum(irate(restart_total[60s]))", "sum(pulse)",
        "sum(histogram_count(exponential))", "sum(histogram_quantile(0.5, exponential))",
    ]:
        pairs.append((expr, None))
    steps = range(boundary-600, end, 10)
    rows = []
    for expr, ref in pairs:
        result = check(root, port, expr, steps, 10, reference=ref)
        if not any(step["rows"] for step in result):
            raise AssertionError((expr, "empty comparison"))
        rows.append(result)
    rows.append(check(root, port, "absent_over_time(pulse[5s])", steps, 10))
    rows.append(check(root, port, "absent_over_time(signed[30s])", steps, 10))
    return rows


def run(seed):
    rng = random.Random(seed)
    base = (int(time.time())//86400-1)*86400-2*HOUR
    counters, batches, tail = fixture(rng, base)
    boundary = base+4*HOUR
    stride = rng.randint(17, 35)
    expressions = list(cases(rng, counters))
    expressions.append((SINGLE, None))
    long = "sum by (lane) (avg_over_time(depth[3h]))"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        cfg = root / "prometheus.yml"
        cfg.write_text("global: {}\notlp:\n  translation_strategy: NoTranslation\n"
                       "storage:\n  tsdb:\n    out_of_order_time_window: 1h\n")
        port = free_port()
        args = ["prometheus", f"--config.file={cfg}", f"--storage.tsdb.path={root/'tsdb'}",
                f"--web.listen-address={HOST}:{port}", "--web.enable-otlp-receiver",
                "--enable-feature=otlp-deltatocumulative", "--log.level=error"]

        def ingest(payloads):
            # Graceful shutdown seals the WAL. Use per-batch sync and
            # stop the process without that extra maintenance pass.
            with server(root, sync="0s") as (_, vport):
                for body in payloads:
                    for p, prefix in [(vport, ""), (port, "/api/v1/otlp")]:
                        with contextlib.closing(HTTPConnection(HOST, p, timeout=30)) as conn:
                            send(conn, prefix + "/v1/metrics", body)

        def read(end):
            steps = range(boundary-600, end, stride)
            rows = [check(root, port, expr, steps, stride, model)
                    for expr, model in expressions[:-1]]
            # Visit the late sample at exactly boundary - 60.
            rows.append(check(root, port, expressions[-1][0], range(boundary-600, end, 60), 60))
            rows.append(check(root, port, long, range(base+1800, end, 3*HOUR), 3*HOUR))
            return rows + shared(root, port, boundary, end)

        with running(args, port, "/-/ready"):
            ingest(batches)
            raw = root/"data/raw-metrics-v1"
            if not any(raw.glob("wal2-*")):
                raise AssertionError("missing original WAL")
            before = read(boundary)
            subprocess.run([VELA, "maintain", "--force-compact", "--config", root/"vela.toml",
                            "--data-dir", root/"data"], check=True, timeout=90,
                           stdout=subprocess.DEVNULL)
            if len(list(raw.glob("block-*"))) < 2 or any(raw.glob("wal2-*")):
                raise AssertionError("expected multiple compacted blocks")
            sealed = read(boundary)
            patch = ("sum(patch)", "sum(count_over_time(patch[60s]))")
            for expr in patch:
                check(root, port, expr, range(boundary-60, boundary, 10), 10)
            ingest([tail])
            if not any(raw.glob("wal2-*")) or not any(raw.glob("block-*")):
                raise AssertionError("missing mixed WAL and blocks")
            mixed = read(boundary+600)
            for expr in patch:
                check(root, port, expr, range(boundary-60, boundary+600, 10), 10)
            for expr, (a, b, c) in enumerate(zip(before, sealed, mixed, strict=True)):
                # Compare the same prefix exactly, including quality and order.
                for phase, rows in [("sealed", b), ("mixed", c)]:
                    prefix = [s for s in rows if s["at_ms"] < boundary*1000]
                    for x, y in zip(a, prefix, strict=True):
                        if x != y:
                            raise AssertionError((phase, expr, x, y))
