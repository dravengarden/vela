"""write-smoke.py VELA [RUNNER...]: start `vela serve`, write one OTLP log over HTTP,
and check that the server stays up and counts it. `--version` alone never reaches
the write path, where static builds once crashed (address-0 `libc::getrandom`)."""

import json
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

vela = sys.argv[2:] + [sys.argv[1]]
work = tempfile.mkdtemp()
config = f"{work}/vela.toml"
with open(config, "w", encoding="utf-8") as f:
    f.write(
        'machine = "acceptance"\n'
        f'[server]\nhttp_listen = "127.0.0.1:0"\nquery_socket = "{work}/query.sock"\n'
        f'[storage]\ndata_dir = "{work}/data"\n'
    )
server = subprocess.Popen(
    vela + ["serve", "--config", config],
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    text=True,
)
try:
    url = None
    output = []
    for line in server.stdout:
        output.append(line)
        match = re.search(r"listening on (http://\S+)", line)
        if match:
            url = match.group(1)
            break
    assert url, "vela serve did not start:\n" + "".join(output)
    record = {
        "timeUnixNano": str(time.time_ns()),
        "severityText": "INFO",
        "body": {"stringValue": "release write path"},
    }
    body = {
        "resourceLogs": [
            {
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "acceptance"}}
                    ]
                },
                "scopeLogs": [{"logRecords": [record]}],
            }
        ]
    }
    request = urllib.request.Request(
        url + "/v1/logs", json.dumps(body).encode(), {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        assert response.status == 200, response.status
    time.sleep(1)
    assert server.poll() is None, f"vela serve exited with {server.returncode} after a write"
    with urllib.request.urlopen(url + "/stats", timeout=120) as response:
        stats = json.loads(response.read())
    assert stats["ingest"]["logs_accepted"] == 1, stats
finally:
    server.terminate()
    server.wait(timeout=120)
    shutil.rmtree(work)
print("release write path OK")
