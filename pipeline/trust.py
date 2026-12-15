"""Trust and guardrail verdicts from a run's results rows.

An experiment's results for an as-of day are **untrusted** when its SRM test
flagged that day (p < 0.001, DESIGN.md §9). ``srm_checks`` writes the verdict
into ``results.trust_status`` (migration 0003) for every row the run wrote,
and the dashboard shows a banner for untrusted rows. Units seen in more than
one variant above 0.1% are reported as a warning, not as untrusted (§9 calls
it a data-quality flag).
"""

from __future__ import annotations

import subprocess
from collections import defaultdict

from analysis.store import RESULTS_LOCK

MULTI_VARIANT_WARN = 0.001


def srm_verdicts(rows: list[dict]) -> list[dict]:
    """One verdict per (experiment, as_of_date)."""
    by = defaultdict(list)
    for r in rows:
        by[(r["experiment_id"], r["as_of_date"])].append(r)
    out = []
    for (exp_id, day), rs in sorted(by.items()):
        primary = [r for r in rs if r["metric_role"] == "primary"] or rs
        n = sum(r["n"] for r in primary)
        mv = sum(r["n_multi_variant"] for r in primary)
        flagged = any(r["srm_flag"] for r in rs)
        out.append(
            {
                "experiment_id": exp_id,
                "experiment_key": rs[0]["experiment_key"],
                "as_of_date": day,
                "srm_p_value": rs[0]["srm_p_value"],
                "units": {r["variant"]: r["n"] for r in primary},
                "untrusted": flagged,
                "reasons": ["srm"] if flagged else [],
                "multi_variant_rate": mv / (n + mv) if n + mv else 0.0,
            }
        )
    return out


def latest(verdicts: list[dict]) -> list[dict]:
    last = {}
    for v in verdicts:
        if (
            v["experiment_id"] not in last
            or v["as_of_date"] > last[v["experiment_id"]]["as_of_date"]
        ):
            last[v["experiment_id"]] = v
    return [last[k] for k in sorted(last)]


def guardrails(rows: list[dict]) -> list[dict]:
    """Guardrail status of every treatment variant on each experiment's last as-of day."""
    last = {}
    for r in rows:
        last[r["experiment_id"]] = max(
            last.get(r["experiment_id"], r["as_of_date"]), r["as_of_date"]
        )
    out = []
    for r in rows:
        if r["metric_role"] != "guardrail" or r["is_control"]:
            continue
        if r["as_of_date"] != last[r["experiment_id"]]:
            continue
        out.append(
            {
                "experiment_id": r["experiment_id"],
                "experiment_key": r["experiment_key"],
                "variant": r["variant"],
                "metric": r["metric"],
                "as_of_date": r["as_of_date"],
                "status": r["guardrail_status"],
                "rel_effect": r["rel_effect"],
                "rel_ci": [r["rel_ci_low"], r["rel_ci_high"]],
            }
        )
    return sorted(out, key=lambda x: (x["experiment_id"], x["variant"], x["metric"]))


def update_sql(verdicts: list[dict]) -> str:
    values = ",\n".join(
        f"({int(v['experiment_id'])}, DATE '{v['as_of_date'].isoformat()}', "
        f"{'true' if v['untrusted'] else 'false'}, "
        f"ARRAY[{', '.join(repr(x) for x in v['reasons'])}]::text[])"
        for v in verdicts
    )
    return f"""
WITH t (experiment_id, as_of_date, untrusted, reasons) AS (VALUES
{values}
), u AS (
    UPDATE results r
       SET trust_status = CASE WHEN t.untrusted THEN 'untrusted' ELSE 'trusted' END,
           untrusted_reasons = t.reasons
      FROM t
     WHERE r.experiment_id = t.experiment_id AND r.as_of_date = t.as_of_date
    RETURNING 1
)
SELECT count(*) FROM u"""


def write_postgres(verdicts: list[dict], database_url: str) -> int:
    """Set trust_status on the rows of these (experiment, day) pairs. Returns rows updated."""
    if not verdicts:
        return 0
    p = subprocess.run(
        [
            "psql",
            database_url,
            "-X",
            "-q",
            "-tA",
            "-v",
            "ON_ERROR_STOP=1",
            "--single-transaction",
            "-c",
            RESULTS_LOCK,
            "-c",
            update_sql(verdicts),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if p.returncode != 0:
        raise RuntimeError(f"updating results.trust_status failed: {p.stderr.strip()}")
    return int(p.stdout.strip())
