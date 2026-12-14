"""The dashboard's metric labels are generated from the Python catalogue."""

import json
from pathlib import Path

from analysis.metrics import catalog

DASHBOARD = Path(__file__).resolve().parents[2] / "dashboard" / "src" / "metrics.json"


def test_dashboard_metrics_json_is_current():
    # Regenerate with: uv run python -m analysis.metrics > dashboard/src/metrics.json
    assert json.loads(DASHBOARD.read_text()) == catalog()


def test_direction_is_the_one_field_guardrails_use():
    from analysis.metrics import DIRECTIONS, METRICS, harmful

    assert all(m.direction in DIRECTIONS for m in METRICS.values())
    assert harmful(METRICS["latency_ms"]) == "increase"  # lower is better
    assert harmful(METRICS["revenue"]) == "decrease"  # higher is better
    assert not hasattr(METRICS["revenue"], "harmful")


def test_neutral_metric_cannot_be_a_guardrail(monkeypatch):
    import dataclasses

    import pytest

    from analysis import metrics, spec

    neutral = dataclasses.replace(metrics.METRICS["latency_ms"], direction="neutral")
    monkeypatch.setitem(metrics.METRICS, "latency_ms", neutral)
    d = {
        "experiment_id": 1,
        "key": "x",
        "started_at": "2026-01-10T00:00:00Z",
        "variants": [
            {"key": "control", "is_control": True, "weight": 1},
            {"key": "b", "weight": 1},
        ],
        "primary_metric": "sessions",
        "metrics": ["sessions", "latency_ms"],
        "guardrails": ["latency_ms"],
    }
    with pytest.raises(spec.SpecError, match="neutral"):
        spec.from_dict(d)


def test_catalog_upsert_sql_covers_every_metric():
    from analysis import store
    from analysis.metrics import METRICS

    sql = store.catalog_sql()
    assert sql.startswith("INSERT INTO metric_catalog")
    assert all(f"'{m}'" in sql for m in METRICS)
    assert "ON CONFLICT (metric) DO UPDATE" in sql
