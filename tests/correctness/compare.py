"""Compare two cold CLI readers on the same bytes. Only OLD writes.

With OWN=1 each binary writes a store of its own from the same requests, for
versions with different storage formats. What depends on the layout is left out.
"""
import base64
import contextlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time

from common import HOST, RESOURCE, ask, otlp, resident, send, server


def request_id(i):
    return f"request-{i:08d}-west"


def unique(i):
    """Identifiers as in practice. They are stored as bytes, unlike numbers."""
    h = random.Random(i).randbytes(16).hex()
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


def ulid(i):
    """Letters and digits without a compact form of their own."""
    rng = random.Random(i)
    return "01J" + "".join(rng.choices("0123456789ABCDEFGHJKMNPQRSTVWXYZ", k=23))


def nested(i):
    """An object with an object, an array and an integer in it."""
    def entry(key, value):
        return otlp.ld(1, otlp.s(1, key) + otlp.ld(2, value))
    inner = otlp.ld(6, entry("route", otlp.any_value(f"/item/{i % 6}")))
    items = otlp.ld(5, b"".join(otlp.ld(1, otlp.any_value(v)) for v in ("x", i % 3)))
    fields = entry("http", inner) + entry("list", items) + entry("n", otlp.any_value(i % 11))
    return otlp.s(1, "doc") + otlp.ld(2, otlp.ld(6, fields))


EMPTY = otlp.s(1, "empty") + otlp.ld(2, b"")


def ingest(old, root, rng, base, start, count, special, numbers):
    with server(root, sync="0s", binary=old, segment="8 MiB") as (_, port):
        with contextlib.closing(HTTPConnection(HOST, port, timeout=30)) as conn:
            for first in range(start, start+count, 512):
                logs, spans, gauges, counters, again = [], [], [], [], []
                value = 0
                for i in range(first, min(first+512, start+count)):
                    t = (base+i*500)*10**6
                    trace = (1+i//3).to_bytes(16)
                    span = (1+i).to_bytes(8)
                    tag = rng.choice(["east", "west", "東京", 'a"b', ""])
                    attrs = [("request_id", request_id(i)), ("zone", tag),
                             ("duration_ms", rng.randrange(1000)), ("attempt", i),
                             ("user", f"user-{i:08d}"), ("txn", f"order-{i:08d}"),
                             ("sequence", str(i)), ("worker", str(i+1)),
                             ("uuid", unique(i)), ("key", "k:" + unique(i)[:8]),
                             ("shared", unique(i//9)), ("ulid", ulid(i))]
                    if i % 3:
                        attrs.append(("count", 5 + i % 4))
                    if i % 5:
                        attrs.append(("tier", ["gold", "silver", "bronze"][i % 3]))
                    if i % 97 == 0:
                        attrs.append((f"rare_{i % 3}", f"seldom-{i}"))
                    if i % 7:
                        attrs.append(("optional", str(i) if i % 2 else i))
                    attrs += [("ratio", rng.choice([0.5, -1.25, 1e300, i / 7])),
                              ("flag", i % 5 == 0), ("mixed", [i % 4, str(i % 4), 0.5][i % 3])]
                    if special and i % 3:
                        attrs.append((special, f"own-{i % 8}"))
                    trace, span = (trace, span) if i % 13 else (b"", b"")
                    doc = nested(i) if i % 4 else None
                    logs.append(otlp.log_record(t, rng.choice(["debug", "info", "warn", "error", "fatal"]),
                                                rng.choice(["", f"event {i} {tag}", "same text"]),
                                                attrs, trace, span)
                                + (otlp.ld(6, doc) if doc else b"")
                                + (otlp.ld(6, EMPTY) if i % 9 < 5 else b""))
                    trace, span = (1+i//3).to_bytes(16), (1+i).to_bytes(8)
                    spans.append(otlp.span(trace, span, b"", "fetch " + tag, 2,
                                           t, t+1200000, attrs, i % 3)
                                 + (otlp.ld(9, doc) if doc else b""))
                    # The order of the zones is not that of the lanes, and one
                    # series has a label that is a number.
                    lane = i % 4
                    labels = [("lane", str(lane)), ("zone", "cab"[lane % 3])]
                    value += rng.randrange(10)
                    gauges.append(otlp.number_point(t, 0, rng.uniform(-50, 50), labels))
                    counters.append(otlp.number_point(t, base*10**6-1, value, labels))
                    if numbers and lane == 2:
                        gauges.append(otlp.number_point(t, 0, i, [("lane", 2), ("zone", "n")]))
                    if i % 64 < 8:
                        # A later sample of the same time replaces the first.
                        again.append(otlp.number_point(t, 0, -i, labels))
                    if start:
                        # Samples between those that are already sealed.
                        late = (base + rng.randrange(start)*500 + 250)*10**6
                        gauges.append(otlp.number_point(late, 0, i / 3, labels))
                send(conn, "/v1/logs", otlp.logs_request([(RESOURCE, logs)]))
                send(conn, "/v1/traces", otlp.traces_request([(RESOURCE, spans)]))
                metrics = [otlp.metric("depth", "", gauges, False),
                           otlp.metric("hits_total", "", counters, True)]
                send(conn, "/v1/metrics", otlp.metrics_request([(RESOURCE, metrics)]))
                metrics = [otlp.metric("depth", "", again, False)]
                send(conn, "/v1/metrics", otlp.metrics_request([(RESOURCE, metrics)]))


def seal(old, root):
    data = root / "data"
    for signal in ("logs", "traces"):
        stream = data / signal / "probe"
        subprocess.run([old, "maintain", "--dir", stream, "--force-rotate"],
                       check=True, timeout=60, stdout=subprocess.DEVNULL)
        blocks = [int.from_bytes(f.read_bytes()[-8:-4], "little") for f in stream.glob("*.col")]
        if max(blocks) < 2:
            raise AssertionError("expected a multi-block segment")
    subprocess.run([old, "maintain", "--force-compact", "--config", root / "vela.toml",
                    "--data-dir", data], check=True, timeout=60, stdout=subprocess.DEVNULL)


def damage(data, rng):
    for path in sorted(data.glob("*/*/*.col")):
        raw = bytearray(path.read_bytes())
        footer = int.from_bytes(raw[-32:-24], "little")
        # VLC1 stores the columns before the filters. Pick one of the first
        # compressed frames, leaving the footer and index intact.
        starts, at = [], 16
        while (at := raw.find(b"\x28\xb5\x2f\xfd", at, footer)) >= 0:
            starts.append(at)
            at += 4
        offset = rng.choice(starts[:5])
        raw[offset] ^= 1
        path.write_bytes(raw)


def read(binary, args):
    p = subprocess.run([binary, *args, "--json"], capture_output=True, timeout=60)
    if p.returncode not in (0, 1, 3) or not p.stdout:
        raise RuntimeError((binary, args, p.returncode, p.stderr[:500], p.stdout[:500]))
    doc = json.loads(p.stdout)
    if p.returncode == 1 and doc.get("coverage") != "unavailable":
        raise RuntimeError((binary, args, str(doc)[:500]))
    # Only the top-level elapsed throttle time varies. Keep all scan counts,
    # budgets, source metadata and identically named fields inside records.
    doc.pop("throttled_ms", None)
    return p.returncode, doc


def different(left, right, path="$"):
    if type(left) is type(right):
        if isinstance(left, dict) and left.keys() == right.keys():
            for key in left:
                if diff := different(left[key], right[key], f"{path}.{key}"):
                    return diff
            return None
        if isinstance(left, list) and len(left) == len(right):
            for i, (a, b) in enumerate(zip(left, right)):
                if diff := different(a, b, f"{path}[{i}]"):
                    return diff
            return None
        if not isinstance(left, (dict, list)) and repr(left) == repr(right):
            return None
    return path, repr(left)[:240], repr(right)[:240]


def expression(rng):
    """One of the rollups that share windows, decoding or grouping."""
    width = rng.choice([1, 2, 7, 30, 90, 300, 1200])
    if rng.random() < .5:
        series = "hits_total"
        fn = rng.choice(["rate", "increase", "changes", "resets"])
    else:
        series = "depth"
        fn = rng.choice([f"{f}_over_time" for f in
                         ["sum", "count", "avg", "min", "max", "last", "stddev", "present"]])
    if rng.random() < .3:
        series += rng.choice(['{lane="2"}', '{lane=~"1|3"}', '{lane!="0"}', '{lane="none"}',
                              '{lane=~"none|1"}', '{zone=~"a|b",lane="1"}', '{lane="2"}'])
    inner = f"{fn}({series}[{width}s]"
    inner += f" offset {rng.randint(1, 400)}s)" if rng.random() < .2 else ")"
    outer = rng.choice(["", "sum by (lane) ", "sum by (zone) ", "sum ", "avg without (lane) ", "max by (lane) ",
                        "count ", "topk by (lane) (1, ", "quantile(0.4, "])
    if outer.startswith(("topk", "quantile")):
        return f"{outer}{inner})"
    return f"{outer}({inner})" if outer else inner


NAMES = ["zone", "optional", "attempt", "ratio", "flag", "mixed", "doc", "doc.http.route",
         "doc.n", "empty", "uuid", "ulid", "count", "rare_0", "sequence", "event_name", "span_id", "absent", "duration_ms", "service.name"]


def condition(rng, size, depth=0):
    """A filter over any field, with all operators and types of constants."""
    kind = rng.random()
    if depth < 2 and kind < .4:
        a, b = condition(rng, size, depth+1), condition(rng, size, depth+1)
        return rng.choice([f"({a} and {b})", f"({a} or {b})", f"not ({a})"])
    n = rng.randrange(size)
    path = rng.choice([f'attributes["{rng.choice(NAMES)}"]', "attributes.doc.http.route",
                       "msg", "level", "service", "code", "trace_id", "ts",
                       'resource["service.name"]', "scope.name", "origin.epoch", "redaction.level"])
    value = rng.choice([str(n), str(n % 5), "0.5", "-1.25", "true", f'"{n % 4}"', '"west"',
                        '"error"', '"/item/3"', '""', f'"{1+n//3:032x}"', f'"{1+n:016X}"',
                        '"own-3"', f'"event {n} east"', '"probe"', "null"])
    if path == "level":
        value = '"warn"'
    if rng.random() < .15:
        return f"{path} in [{value}, {rng.choice(['3', chr(34) + '東京' + chr(34)])}]"
    if rng.random() < .2:
        return f'{path} {rng.choice(["=~", "!~"])} "{rng.choice(["^e", "1", "west$", ".*", "/item/[1-3]"])}"'
    return f"{path} {rng.choice(['=', '!=', '<', '<=', '>', '>='])} {value}"


def scans(rng, stream, base, size, threads):
    """Scans that can read just the columns they need."""
    bounds = []
    if rng.random() < .4:
        at = base + rng.randrange(size)*500
        bounds = ["--from", str(at), "--to", str(at + rng.choice([0, 500, 700000]))]
    for _ in range(6):
        dims = rng.sample(["level", "service", "code", "field:level", "field:code",
                           "field:service", *NAMES], rng.randint(1, 3))
        args = ["agg", "--dir", stream, "--group-by", ",".join(dims), "--top", "7"]
        args += ["--metric-field", rng.choice(NAMES)] if rng.random() < .7 else []
        args += ["--filter", condition(rng, size)] if rng.random() < .5 else []
        args += ["--bucket", "5m"] if rng.random() < .2 else []
        args += ["--level", rng.choice(["debug", "warn", "fatal"])] if rng.random() < .3 else []
        yield [*args, *bounds, *threads]
    # Text that only a rare attribute, or one with the name of an id, has.
    # Values are stored one after the other. No row has the last two terms.
    for term in ("seldom", "own-3", "westrequest", f"{rng.randrange(10)}user-"):
        yield ["query", "--dir", stream, "--contains", term, "--limit", "500", *threads]
    for _ in range(8):
        args = ["query", "--dir", stream, "--limit", str(rng.choice([1, 20, 500]))]
        args += ["--filter", condition(rng, size)] if rng.random() < .7 else []
        args += ["--contains", rng.choice(["EAST", "own-", "/item/4", "same", "otel", "probe", "京",
                                           "9", "vela-bench"])] if rng.random() < .5 else []
        args += ["--where", f"{rng.choice(NAMES)}={rng.choice(['west', '3', 'true', '0.5'])}"
                 ] if rng.random() < .3 else []
        args += ["--level", rng.choice(["debug", "warn", "error"])] if rng.random() < .3 else []
        yield [*args, *bounds, *threads]


def questions(data, tmp, rng, base, size, old, external):
    threads = ["--profile", "performance", "--max-threads", str(rng.randint(1, 4))]
    i = rng.randrange(size)
    trace = f"{1+i//3:032x}"
    for signal in ("logs", "traces"):
        for stream in sorted((data / signal).glob("*")):
            if not stream.is_dir():
                continue
            if external:
                _, doc = read(old, ["query", "--dir", stream, "--limit", "32", *threads])
                rows = doc.get("records", [])
                trace = next((r["trace_id"] for r in rows if r.get("trace_id")), trace)
                if rows:
                    yield ["query", "--dir", stream, "--contains",
                           rng.choice(rows)["msg"][:12] or "event", *threads]
            for term in ("east", rng.choice(["fetch", "event", "東京", "missing"])):
                yield ["query", "--dir", stream, "--contains", term, "--limit", "29", *threads]
            yield ["query", "--dir", stream, "--filter",
                   f'attributes.request_id in ["{request_id(i)}", "absent"]', *threads]
            yield ["agg", "--dir", stream, "--group-by", rng.choice(["zone", "level,zone"]),
                   "--metric-field", "duration_ms", *threads]
            yield from scans(rng, stream, base, size, threads)
        if not (data / signal).is_dir():
            continue
        # Values of many texts are compared in their stored form, but only by
        # plans of one field. Ask for rows all over the blocks.
        wanted = [("request_id", request_id(i+100000)), ("zone", "north"),
                  ("zone", rng.choice(["west", "東京", ""]))]
        for n in [0, size-1, 4095, 4096, *(rng.randrange(size) for _ in range(4))]:
            wanted += [("uuid", unique(n)), ("key", "k:" + unique(n)[:8]),
                       ("uuid", unique(n)[:-1] + "0"), ("uuid", unique(n).upper()),
                       ("shared", unique(n//9)), ("ulid", ulid(n)), ("ulid", ulid(n)[:-1])]
            wanted.append(rng.choice([("request_id", request_id(n)), ("user", f"user-{n:08d}"),
                                      ("txn", f"order-{n:08d}"), ("sequence", str(n)),
                                      ("optional", str(n)), ("attempt", str(n))]))
        for field, target in wanted:
            fields = {"a": {"attr": "attributes."+field, "type": "string",
                            "missing": rng.choice(["exclude", "unknown"])}}
            select = "a == " + json.dumps(target, ensure_ascii=False)
            if rng.random() < .3:
                select += ' || a == "' + rng.choice([request_id(7), "north", "8"]) + '"'
            grouped = rng.random() < .3
            if grouped:
                fields["z"] = {"attr": "service", "type": "string", "missing": "exclude"}
            plan = {"version": 1, "fields": fields, "select": select,
                    "group_by": ["z"] if grouped else [], "reduce": {"n": {"op": "count"}}}
            file = tmp / "plan.json"
            file.write_text(json.dumps(plan))
            yield ["plan", "run", "--data-dir", data, "--signal", signal, "--file", file, *threads]
        # A count of one value, of fields that some rows do not have.
        for name, kind, target in [("tier", "string", "gold"), ("tier", "string", "iron"),
                                   ("count", "int", rng.randrange(4, 10)),
                                   ("attempt", "int", rng.randrange(size)),
                                   ("optional", "int", rng.randrange(size))]:
            fields = {"a": {"attr": "attributes."+name, "type": kind,
                            "missing": rng.choice(["exclude", "unknown"])}}
            plan = {"version": 1, "fields": fields, "select": "a == " + json.dumps(target),
                    "group_by": [], "reduce": {"n": {"op": "count"}}}
            file.write_text(json.dumps(plan))
            yield ["plan", "run", "--data-dir", data, "--signal", signal, "--file", file, *threads]
        # More groups than a plan may have.
        for name, most in [("zone", rng.randint(1, 5)), ("shared", rng.choice([1, 7, 300]))]:
            fields = {"k": {"attr": "attributes."+name, "type": "string", "missing": "unknown"}}
            plan = {"version": 1, "fields": fields, "group_by": ["k"], "max_groups": most,
                    "reduce": {"n": {"op": "count"}}}
            file.write_text(json.dumps(plan))
            yield ["plan", "run", "--data-dir", data, "--signal", signal, "--file", file, *threads]
        # Groups of a whole column: numbers, texts, and both with missing values.
        for name, kind in [("count", "int"), ("attempt", "int"), ("zone", "string"),
                           (rng.choice(["flag", "mixed", "empty"]), "string")]:
            fields = {"k": {"attr": "attributes."+name, "type": kind, "missing": "unknown"}}
            plan = {"version": 1, "fields": fields, "select": "true", "group_by": ["k"],
                    "reduce": {"n": {"op": "count"}}}
            file.write_text(json.dumps(plan))
            yield ["plan", "run", "--data-dir", data, "--signal", signal, "--file", file, *threads]
    if any((data / s).is_dir() for s in ("logs", "traces")):
        for tid in (trace, "f"*32):
            yield ["trace", tid, "--data-dir", data, *threads]
    if (data / "raw-metrics-v1").is_dir():
        if external:
            now = int(time.time())*1000
            _, schema = read(old, ["metrics", "schema", "--dir", data, "--from",
                                   str(now-7*86400000), "--to", str(now), *threads])
            choices = [r for r in schema.get("results", [])
                       if re.fullmatch(r"[a-zA-Z_:][a-zA-Z0-9_:]*", r["name"])]
            if choices:
                metric = rng.choice(choices)
                end = now - metric["freshness_ns"]//1000000
                yield ["metrics", "query", "--dir", data, "--expr", f'sum({metric["name"]})',
                       "--from", str(end-3600000), "--to", str(end), "--step", "1m", *threads]
        for expr in ['depth{lane="%d"}' % rng.randrange(4),
                     f"sum by (lane) (rate(hits_total[{rng.randrange(30, 240)}s]))",
                     "sum by (zone) (rate(hits_total[60s]))", 'depth{lane="2"}', 'depth{lane=~"none|1"}',
                     rng.choice(["max_over_time(depth[3m])", "topk(2, depth)"]),
                     rng.choice(['depth{lane="1"} - depth', "hits_total / hits_total",
                                 'depth{lane=~"2|3"} + depth{lane=~"1|2"}']),
                     *(expression(rng) for _ in range(8))]:
            # Ends on a sample, between two, or after all of them. Steps are
            # shorter and longer than the windows.
            start = base + rng.randrange(300000)
            end = base + size*500 + rng.choice([0, 1, -499, 400000])
            step = rng.choice([500, 1500, 7000, 60000, 333000])
            step = max(step, (end-start)//900)
            yield ["metrics", "query", "--dir", data, "--expr", expr, "--from", str(start),
                   "--to", str(end), "--step", f"{step}ms", *threads]


def request(args, tmp, base, size):
    """The question of a CLI call for a resident server, if it has one."""
    ranged = {"from_ms": base - 1000, "to_ms": base + size*500 + 1000}
    if args[:2] == ["plan", "run"]:
        op = {"op": "plan", "signal": args[args.index("--signal")+1],
              "plan": json.loads((tmp / "plan.json").read_text())}
    elif args[:2] == ["metrics", "query"]:
        value = {name: args[args.index(name)+1] for name in ("--expr", "--from", "--to", "--step")}
        op = {"op": "metrics", "query": value["--expr"],
              "step_ms": max(int(value["--step"].removesuffix("ms")), 2000)}
        ranged = {"from_ms": int(value["--from"]), "to_ms": int(value["--to"]) + 1}
    else:
        return None
    return {"v": 1, "operation": op, "targets": {"mode": "local"}, "range": ranged,
            "budget": {"deadline_ms": 30000, "max_rows": 4096, "max_bytes": 4194304, "max_groups": 4096}}


# Times and identities of a run.
VOLATILE = {"elapsed_ms", "throttled_ms", "epoch", "node_id", "received_unix_nano", "observed_at_ms",
            "as_of_ms", "latency_ms", "freshness_ns", "wall_ms", "cpu_ms"}


def pages(rng, base, size, trace):
    """Questions with answers that can exceed the bytes that they may have."""
    everything = {"from_ms": base - 1000, "to_ms": base + size*500 + 1000}
    for op in [{"op": "records"}, {"op": "records", "filter": 'attributes.zone = "west"'},
               {"op": "logs"}, {"op": "logs", "contains": "same"},
               {"op": "aggregate", "group_by": "shared"}, {"op": "trace", "trace_id": trace}]:
        budget = {"deadline_ms": 30000, "max_rows": rng.choice([3, 100, 1000]),
                  "max_bytes": rng.randrange(6000, 60000), "max_groups": 1000}
        yield {"v": 1, "operation": op, "targets": {"mode": "local"}, "range": everything,
               "budget": budget}


def place(cursor):
    """The time and the scope of a cursor, without the time of the query and
    the identity of the store."""
    doc = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
    return doc["h"], doc["k"][0]


def steady(value):
    if isinstance(value, dict):
        return {k: place(v) if k == "cursor" and v else steady(v)
                for k, v in value.items() if k not in VOLATILE}
    return [steady(v) for v in value] if isinstance(value, list) else content(value)


def warm(old, new, root, other, seed, base, rows):
    """Resident servers keep dictionaries, footers and postings between
    queries. Ask everything twice and in the same order."""
    rng = random.Random(seed)
    asked = [q for args in questions(root / "data", root, rng, base, rows, old, False)
             if (q := request(args, root, base, rows))]
    for _ in range(8):
        asked += pages(rng, base, rows, f"{1+rng.randrange(rows)//3:032x}")
    with resident(root, old) as left, resident(other, new) as right:
        for turn in range(2):
            for q in asked:
                # The digits of a duration can decide if one more row fits.
                for _ in range(4):
                    before, after = steady(ask(left, q)), steady(ask(right, q))
                    if "data" not in before:
                        raise AssertionError((seed, "resident", q, before))
                    if not (diff := different(before, after)):
                        break
                if diff:
                    raise AssertionError((seed, "resident", turn, q, diff))


# What differs between two stores of the same requests.
LAYOUT = set()
STORE = re.compile(r"\S*/(old|new)/data")


def content(value):
    if isinstance(value, tuple):
        return tuple(content(v) for v in value)
    if isinstance(value, dict):
        return {k: content(v) for k, v in value.items() if k not in LAYOUT}
    if isinstance(value, list):
        return [content(v) for v in value]
    return STORE.sub("data", value) if isinstance(value, str) else value


def cycle(old, new, seed):
    rng = random.Random(seed)
    base = (int(time.time())-3600)*1000
    size = rng.randint(4200, 5200)
    # Names that also exist outside of the attributes. Every second store has one.
    special = ["", "span_id", "", "event_name", "", "service", "", "legacy.code", "span_id",
               "legacy.id"][seed % 10]
    numbers = seed % 2 == 0
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        external = os.environ.get("STORE")
        own = os.environ.get("OWN") == "1" and not external
        writers = [(old, root)]
        if own:
            root = root / "old"
            writers = [(old, root), (new, Path(folder) / "new")]
            for _, place in writers:
                place.mkdir()
        data = Path(external).resolve(strict=True) if external else root / "data"
        if external and not any((data/s).is_dir() for s in ("logs", "traces", "raw-metrics-v1")):
            raise ValueError("STORE must be a Vela data root")
        phases = ["existing"] if external else ["active", "sealed", "mixed", "resealed", "damaged"]
        for phase in phases[:4 if own else 5]:
            state = rng.getstate()
            for binary, place in writers:
                rng.setstate(state)
                if phase == "active":
                    ingest(binary, place, rng, base, 0, size, special, numbers)
                elif phase in ("sealed", "resealed"):
                    seal(binary, place)
                elif phase == "mixed":
                    ingest(binary, place, rng, base, size, 200, special, numbers)
            if phase == "damaged":
                shutil.copytree(data, root / "clean")
                damage(data, rng)
            # Include the new samples and trace IDs after reopening the store.
            rows = size + 200 if phase in ("mixed", "resealed", "damaged") else size
            for args in questions(data, root, rng, base, rows, old, external):
                before = read(old, args)
                if own:
                    moved = [writers[1][1] / a.relative_to(root) if isinstance(a, Path)
                             and a.is_relative_to(data) else a for a in args]
                    before, after = content(before), content(read(new, moved))
                else:
                    after = read(new, args)
                # Random windows can be empty, start before all samples or have
                # one sample, plans meet missing values and numbers, and scans reach
                # a limit. The quality of both answers is compared below.
                silent = args[0] != "trace" and before[0] == 3
                if not external and phase != "damaged" and before[0] != 0 and not silent:
                    raise AssertionError((seed, phase, args, before[1].get("reasons")))
                diff = different(list(before), list(after))
                if diff and phase == "damaged" and before[0] == 3:
                    # NEW did not need the damaged column. Then its answer has
                    # to be the one from before the damage.
                    moved = [root / "clean" / a.relative_to(data) if isinstance(a, Path)
                             and a.is_relative_to(data) else a for a in args]
                    clean = json.dumps(read(old, moved)).replace(f"{root}/clean", str(data))
                    diff = different(json.loads(clean), list(after))
                if diff:
                    plan = (root / "plan.json").read_text() if args[0] == "plan" else ""
                    raise AssertionError((seed, phase, args, plan, diff))
            if phase in ("sealed", "resealed") and not external:
                place = writers[-1][1]
                if not own:
                    place = Path(folder) / ("copy-" + phase)
                    place.mkdir()
                    shutil.copytree(data, place / "data", copy_function=shutil.copy2)
                warm(old, new, root, place, seed, base, rows)


def main(old, new, seed, minutes):
    deadline = time.monotonic() + 60 * float(minutes)
    seed = int(seed)
    while True:
        print(f"compare seed={seed}", flush=True)
        cycle(old, new, seed)
        if time.monotonic() >= deadline:
            return
        seed += 1


if __name__ == "__main__":
    main(*sys.argv[1:])
