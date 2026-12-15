"""Run-date semantics and failure alerts of the Airflow DAGs, without Airflow."""

import datetime as dt

import pytest

from pipeline import dagrun, steps
from pipeline.config import Config
from pipeline.testing import read_alerts

D = dt.date.fromisoformat
UTC = dt.UTC


def test_scheduled_run_analyses_the_day_before():
    # The run firing at 02:00 on 03-09 (its logical date) analyses 03-08.
    fire = dagrun.fire_time(D("2026-03-08"))
    assert fire == dt.datetime(2026, 3, 9, 2, tzinfo=UTC)
    assert dagrun.run_date(None, fire) == D("2026-03-08")
    assert dagrun.run_date({}, fire.astimezone(dt.timezone(dt.timedelta(hours=-5)))) == D(
        "2026-03-08"
    )


def test_conf_run_date_wins_and_bad_intervals_are_refused():
    assert dagrun.run_date({"run_date": "2026-03-03"}, None) == D("2026-03-03")
    assert dagrun.run_date({"run_date": "2026-03-03"}, dt.datetime(2026, 4, 1, tzinfo=UTC)) == D(
        "2026-03-03"
    )
    with pytest.raises(ValueError, match="no conf run_date"):
        dagrun.run_date({}, None)
    with pytest.raises(ValueError, match="not a 02:00 UTC fire time"):  # a trigger at "now"
        dagrun.run_date(None, dt.datetime(2026, 3, 8, 13, 7, tzinfo=UTC))
    with pytest.raises(ValueError, match="not a 02:00 UTC fire time"):  # an interval start
        dagrun.run_date(None, dt.datetime(2026, 3, 8, tzinfo=UTC))


def test_bounds_and_trigger():
    lo, hi = dagrun.bounds("2026-11-16", "2026-11-29")
    # First tick at or after lo is 11-17 02:00 (analyses 11-16); the last is 11-30 02:00.
    # Every logical date is at or after lo, so every run gets its task instances.
    assert lo == dt.datetime(2026, 11, 17, tzinfo=UTC) <= dagrun.fire_time(D("2026-11-16"))
    assert hi == dt.datetime(2026, 11, 30, 2, tzinfo=UTC)
    assert dagrun.bounds("2026-11-16", None)[1] is None
    assert dagrun.trigger({"trigger": "late_data"}, "operator_triggered") == "late_data"
    assert dagrun.trigger(None, "DagRunType.BACKFILL_JOB") == "backfill_job"
    assert dagrun.trigger({}, "scheduled") == "scheduled"


def test_failure_alert_only_for_unexpected_errors(tmp_path, webhook):
    url, out = webhook
    cfg = Config(tmp_path, tmp_path, "x.json", alert_webhook=url)
    day = D("2026-03-05")
    for quiet in (steps.BlockingCheckFailed("x"), steps.WarningCheckFailed("y"),
                  steps.RunFailed("z")):  # fmt: skip
        assert not dagrun.failure_alert(cfg, "abplatform_daily", "r", "t", day, quiet)
    assert dagrun.failure_alert(
        cfg, "abplatform_daily", "scheduled__x", "unit_metrics", day, OSError("disk full")
    )
    (a,) = read_alerts(out)
    assert a["level"] == "error" and a["title"] == "abplatform_daily failed for 2026-03-05"
    assert a["details"] == {
        "run_id": "scheduled__x",
        "partition": "2026-03-05",
        "task": "unit_metrics",
        "error": "OSError: disk full",
    }
