"""Run every query of the Grafana dashboard against Prometheus over the
dashboard's default time range and report how many series each returns, with
each series' last value (phase 16: "no made-up panels").

    python deploy/monitoring/check_panels.py [--prometheus http://localhost:19090] [--range 1h]

Grafana's $__rate_interval is replaced by 2m (4 x the 30 s scrape interval).
Exits 1 if any query returns no series in the range. Standard library only.
"""

import argparse
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

DASHBOARD = Path(__file__).resolve().parents[1] / "helm/abplatform/files/grafana-dashboard.json"


def query(base: str, expr: str, seconds: int) -> list:
    now = time.time()
    url = f"{base}/api/v1/query_range?" + urllib.parse.urlencode(
        {"query": expr, "start": now - seconds, "end": now, "step": "30"}
    )
    with urllib.request.urlopen(url, timeout=10) as r:
        body = json.load(r)
    if body.get("status") != "success":
        raise RuntimeError(body)
    return body["data"]["result"]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--prometheus", default="http://localhost:19090")
    ap.add_argument("--range", default="1h", help="Nh or Nm (the dashboard default is 1h)")
    a = ap.parse_args()
    seconds = int(a.range[:-1]) * {"h": 3600, "m": 60}[a.range[-1]]
    panels = json.loads(DASHBOARD.read_text())["panels"]
    empty = 0
    for p in panels:
        for t in p.get("targets", []):
            expr = t["expr"].replace("$__rate_interval", "2m")
            res = query(a.prometheus, expr, seconds)
            keep = ("redpanda_topic", "service", "experiment", "status", "topic")
            vals = ", ".join(
                f"{v['values'][-1][1][:10]}"
                + (
                    f" { ({k: x for k, x in v['metric'].items() if k in keep}) }"
                    if v["metric"]
                    else ""
                )
                for v in res[:3]
            )
            print(
                f"{'OK  ' if res else 'NONE'} {p['title']!r} [{t.get('refId', '')}] "
                f"{len(res)} series: {vals}"
            )
            empty += not res
    print(f"{empty} quer{'y' if empty == 1 else 'ies'} without data in the last {a.range}")
    return 1 if empty else 0


if __name__ == "__main__":
    sys.exit(main())
