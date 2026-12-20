"""Local processes and OTLP fixtures shared by the two black-box tests."""
import contextlib
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bench/sota"))
from sotabench import otlp

VELA = os.environ.get("VELA", "rust/target/debug/vela")
RESOURCE = (("service.name", "probe"),)
HOST = "127.0.0.1"


def free_port():
    with socket.socket() as sock:
        sock.bind((HOST, 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def running(args, port, health):
    with subprocess.Popen(args, stdout=subprocess.DEVNULL) as proc:
        try:
            deadline = time.monotonic() + 20
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    with contextlib.closing(http.client.HTTPConnection(HOST, port, timeout=2)) as conn:
                        conn.request("GET", health)
                        if conn.getresponse().status == 200:
                            break
                except OSError:
                    pass
                time.sleep(.03)
            else:
                raise RuntimeError(f"{args} failed readiness, exit={proc.poll()}")
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=10)


@contextlib.contextmanager
def server(root, sync="1s", binary=VELA, segment="64 KiB"):
    port = free_port()
    config = root / "vela.toml"
    config.write_text(f'''machine = "probe"
[server]
http_listen = "{HOST}:{port}"
query_socket = "{root / 'q.sock'}"
[storage]
data_dir = "{root / 'data'}"
[signals.logs]
segment_bytes = "{segment}"
sync_interval = "{sync}"
[signals.traces]
mode = "full"
sync_interval = "{sync}"
[signals.metrics]
sync_interval = "{sync}"
''')
    with running([binary, "serve", "--config", config], port, "/healthz") as proc:
        yield proc, port


def send(conn, path, body):
    conn.request("POST", path, body, {"Content-Type": "application/x-protobuf"})
    response = conn.getresponse()
    payload = response.read()
    # The protobuf success response is empty. Never credit partial success.
    if response.status not in (200, 204) or payload:
        raise RuntimeError((path, response.status, payload[:300]))


def ask(stream, request):
    """One request line to a resident server, and its answer."""
    stream.write(json.dumps(request).encode() + b"\n")
    stream.flush()
    line = stream.readline()
    if not line:
        raise RuntimeError("the query socket was closed")
    return json.loads(line)


@contextlib.contextmanager
def resident(root, binary=VELA):
    """A server that keeps its caches, with a connection for queries."""
    with server(root, sync="0s", binary=binary):
        with contextlib.closing(socket.socket(socket.AF_UNIX)) as sock:
            sock.settimeout(60)
            sock.connect(str(root / "q.sock"))
            with sock.makefile("rwb") as stream:
                ask(stream, {"hello": 1})
                yield stream


def query(*args):
    p = subprocess.run([VELA, *args, "--json"], stdout=subprocess.PIPE, timeout=30)
    if p.returncode not in (0, 3):
        raise RuntimeError((args, p.returncode, p.stdout[:300]))
    return json.loads(p.stdout)
