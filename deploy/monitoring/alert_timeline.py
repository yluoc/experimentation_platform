"""Timeline of the PipelineRunFailed drill (deploy/monitoring/alert-drill.sh).

    python deploy/monitoring/alert_timeline.py --runs FILE --prometheus URL \
        --receiver alerts.jsonl --fail-day YYYY-MM-DD

--runs holds "id run_date status finished_at" lines, newest first (psql -At).
From Prometheus it reads, at a 5 s step, when abp_pipeline_last_run_success
first showed the failure and when ALERTS{alertname="PipelineRunFailed"} first
showed pending and firing. From the receiver file it takes the first firing
and the first resolved payload. Standard library only.
"""

import argparse
import datetime as dt
import json
import sys
import urllib.parse
import urllib.request


def ts(s: str) -> dt.datetime:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


def first(base: str, expr: str, start: dt.datetime, end: dt.datetime, want: float | None = None):
    q = urllib.parse.urlencode(
        {"query": expr, "start": start.timestamp(), "end": end.timestamp(), "step": "5"}
    )
    with urllib.request.urlopen(f"{base}/api/v1/query_range?{q}", timeout=20) as r:
        res = json.load(r)["data"]["result"]
    pts = sorted(
        (float(t), float(v))
        for s in res
        for t, v in s["values"]
        if want is None or float(v) == want
    )
    return dt.datetime.fromtimestamp(pts[0][0], dt.UTC) if pts else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", required=True)
    ap.add_argument("--prometheus", required=True)
    ap.add_argument("--receiver", required=True)
    ap.add_argument("--fail-day", required=True)
    a = ap.parse_args()

    runs = [ln.split() for ln in open(a.runs) if ln.strip()]
    failed = next(r for r in runs if r[1] == a.fail_day and r[2] == "failed")
    t_fail = ts(failed[3])
    later_ok = [r for r in runs if r[2] == "success" and ts(r[3]) > t_fail]
    t_ok = ts(later_ok[-1][3]) if later_ok else None

    end = (t_ok or t_fail) + dt.timedelta(minutes=10)
    base = a.prometheus
    t_metric = first(
        base, "abp_pipeline_last_run_success", t_fail - dt.timedelta(seconds=5), end, 0
    )
    alert = 'ALERTS{alertname="PipelineRunFailed",alertstate="%s"}'
    t_pending = first(base, alert % "pending", t_fail, end)
    t_firing = first(base, alert % "firing", t_fail, end)

    fired = resolved = None
    for ln in open(a.receiver):
        if not ln.strip():
            continue
        p = json.loads(ln)
        for al in p["alerts"]:
            if al["labels"]["alertname"] != "PipelineRunFailed":
                continue
            got = ts(p["received_at"])
            if got < t_fail:
                continue
            if al["status"] == "firing" and fired is None:
                fired = (got, p)
            if al["status"] == "resolved" and resolved is None and t_ok and got >= t_ok:
                resolved = (got, p)

    def row(label, t):
        if t is None:
            return f"  {label:58s} -"
        return f"  {label:58s} {t:%H:%M:%S}Z  +{(t - t_fail).total_seconds():5.0f} s"

    print(
        f"PipelineRunFailed drill: run {failed[0]} for {a.fail_day}, "
        f"failed at {t_fail:%Y-%m-%d %H:%M:%S}Z"
    )
    print("(Prometheus times are 5 s query_range steps; scrape and rule evaluation every 30 s)")
    print(row("run marked failed in pipeline_runs (finished_at)", t_fail))
    print(row("abp_pipeline_last_run_success == 0 first seen", t_metric))
    print(row("ALERTS pending first seen (rule has no 'for', so brief)", t_pending))
    print(row("ALERTS firing first seen", t_firing))
    print(row("Alertmanager firing payload received by the webhook", fired and fired[0]))
    if t_ok:
        print(row("successful re-run finished", t_ok))
        print(
            row("Alertmanager resolved payload received by the webhook", resolved and resolved[0])
        )
    if fired:
        al = next(x for x in fired[1]["alerts"] if x["labels"]["alertname"] == "PipelineRunFailed")
        print("\nfiring payload (the alert):")
        print(
            json.dumps(
                {k: al[k] for k in ("status", "labels", "annotations", "startsAt")}, indent=2
            )
        )
    return 0 if fired else 1


if __name__ == "__main__":
    sys.exit(main())
