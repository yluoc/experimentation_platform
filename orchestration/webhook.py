"""Webhook stub: a local HTTP endpoint that appends every POSTed alert to a file.

    uv run python -m orchestration.webhook --port 8765 --out data/alerts.jsonl

Stands in for Slack/PagerDuty so alerting is demoable offline. One JSON
object per line, as received, plus the time it arrived.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def make_server(out: Path, host: str = "127.0.0.1", port: int = 8765) -> ThreadingHTTPServer:
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802 (http.server API)
            n = int(self.headers.get("Content-Length", 0))
            try:
                body = json.loads(self.rfile.read(n) or b"{}")
            except json.JSONDecodeError:
                self.send_response(400)
                self.end_headers()
                return
            body["received_at"] = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
            with lock, open(out, "a") as f:
                f.write(json.dumps(body, sort_keys=True) + "\n")
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args):  # keep the console quiet
            pass

    return ThreadingHTTPServer((host, port), Handler)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m orchestration.webhook", description=__doc__)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--out", default="data/alerts.jsonl")
    a = p.parse_args(argv)
    srv = make_server(Path(a.out), a.host, a.port)
    print(f"webhook stub: POST http://{a.host}:{a.port}/ -> {a.out}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
