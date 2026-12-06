"""The dashboard's metric labels are generated from the Python catalogue."""

import json
from pathlib import Path

from analysis.metrics import catalog

DASHBOARD = Path(__file__).resolve().parents[2] / "dashboard" / "src" / "metrics.json"


def test_dashboard_metrics_json_is_current():
    # Regenerate with: uv run python -m analysis.metrics > dashboard/src/metrics.json
    assert json.loads(DASHBOARD.read_text()) == catalog()
