"""Each analysis/sql stage on tiny hand-written inputs with hand-computed answers.

Inputs are written as Parquet in the sink's layout (date=/hour= directories,
TIMESTAMP(MICROS, UTC) columns) by DuckDB itself, so these tests do not need
the Go helpers.

Experiment 1 runs [2026-01-10, 2026-01-13), pre-period [01-08, 01-10),
metrics sessions (mean) and ctr (ratio, clicks / impressions). Units:

- u1 control, exposed 01-10 10:00 (the exposure is delivered twice). Pre-period
  sessions 3. Sessions 2 on 01-10 and 1 on 01-12; 4 impressions and 1 click on
  01-10. A session in the date=2026-01-01 partition (before the read range) is
  never read.
- u2 treatment, exposed 01-10 12:00, then control 01-11 08:00: in two
  variants, excluded from 01-11 on. Sessions 5 on 01-10, 1 on 01-12.
- u3 treatment, exposed 01-11 09:00: 1 session, 2 impressions, 0 clicks.
- u4: control and treatment exposures at the same instant 01-12 00:00: the
  smaller variant key (control) wins and the unit is excluded from the start.
- u5: exposed before the start; u6: exposed to an unregistered variant;
  u7: an exposure under late/. None of them is in the experiment.
"""

from __future__ import annotations

import datetime as dt
import math
from pathlib import Path

import duckdb
import pytest
from scipy import stats as sps

from analysis import spec as spec_mod
from analysis import sqlengine
from analysis.stats.ratio import ratio_estimate

SPEC = spec_mod.from_dict(
    {
        "experiment_id": 1,
        "key": "stages",
        "started_at": "2026-01-10T00:00:00Z",
        "stopped_at": "2026-01-13T00:00:00Z",
        "pre_days": 2,
        "primary_metric": "sessions",
        "guardrails": [],
        "metrics": ["sessions", "ctr"],
        "variants": [
            {"key": "control", "weight": 0.5, "is_control": True},
            {"key": "treatment", "weight": 0.5},
        ],
    }
)
RUN_DATE = dt.date(2026, 1, 20)

_n = 0


def _eid() -> str:
    global _n
    _n += 1
    return f"e{_n}"


def X(ts, unit, variant, eid=None, ingest_delay_s=1, partition=0, offset=0):
    return dict(
        event_id=eid or _eid(),
        ts=ts,
        unit_id=unit,
        variant=variant,
        ingest_delay_s=ingest_delay_s,
        partition=partition,
        offset=offset,
    )


def M(ts, unit, metric, value):
    return dict(event_id=_eid(), ts=ts, unit_id=unit, metric_name=metric, value=value)


EXPOSURES = [
    X("2026-01-10 10:00:00", "u1", "control", eid="dup", ingest_delay_s=1, offset=1),
    X("2026-01-10 10:00:00", "u1", "control", eid="dup", ingest_delay_s=5, offset=2),
    X("2026-01-10 12:00:00", "u2", "treatment"),
    X("2026-01-11 08:00:00", "u2", "control"),
    X("2026-01-11 09:00:00", "u3", "treatment"),
    X("2026-01-12 00:00:00", "u4", "treatment"),
    X("2026-01-12 00:00:00", "u4", "control"),
    X("2026-01-09 12:00:00", "u5", "treatment"),
    X("2026-01-10 12:00:00", "u6", "zzz"),
]
METRICS_EV = [
    M("2026-01-09 10:00:00", "u1", "sessions", 3.0),
    M("2026-01-10 11:00:00", "u1", "sessions", 2.0),
    M("2026-01-12 09:00:00", "u1", "sessions", 1.0),
    M("2026-01-10 11:00:00", "u1", "impressions", 4.0),
    M("2026-01-10 11:00:00", "u1", "clicks", 1.0),
    M("2026-01-01 11:00:00", "u1", "sessions", 100.0),  # outside the read range
    M("2026-01-10 13:00:00", "u2", "sessions", 5.0),
    M("2026-01-12 13:00:00", "u2", "sessions", 1.0),
    M("2026-01-11 10:00:00", "u3", "sessions", 1.0),
    M("2026-01-11 10:00:00", "u3", "impressions", 2.0),
    M("2026-01-11 10:00:00", "u3", "clicks", 0.0),
]


def write_topic(
    con,
    root: Path,
    topic: str,
    rows: list[dict],
    sub: str = "",
    unit_type: str = "user_id",
    experiment_id: int = 1,
) -> None:
    """One Parquet file per (date, hour), in the sink's directory layout."""
    by_hour: dict = {}
    for r in rows:
        t = dt.datetime.fromisoformat(r["ts"])
        by_hour.setdefault((t.date(), t.hour), []).append(r)
    for (day, hour), rs in by_hour.items():
        d = root / sub / topic / f"date={day}" / f"hour={hour:02d}"
        d.mkdir(parents=True, exist_ok=True)
        if topic == "exposures":
            con.execute(
                "CREATE OR REPLACE TEMP TABLE t (event_id VARCHAR, ts TIMESTAMPTZ, unit_id VARCHAR,"
                " unit_type VARCHAR, experiment_id BIGINT, layer_id BIGINT, variant VARCHAR,"
                " config_version BIGINT, ingest_ts TIMESTAMPTZ, kafka_partition INTEGER,"
                " kafka_offset BIGINT)"
            )
            con.executemany(
                "INSERT INTO t VALUES (?, CAST(? AS TIMESTAMPTZ), ?, ?, ?, 1, ?, 1,"
                " CAST(? AS TIMESTAMPTZ) + to_seconds(?), ?, ?)",
                [
                    [
                        r["event_id"],
                        r["ts"],
                        r["unit_id"],
                        unit_type,
                        experiment_id,
                        r["variant"],
                        r["ts"],
                        r["ingest_delay_s"],
                        r["partition"],
                        r["offset"],
                    ]
                    for r in rs
                ],
            )
        else:
            con.execute(
                "CREATE OR REPLACE TEMP TABLE t (event_id VARCHAR, ts TIMESTAMPTZ, unit_id VARCHAR,"
                " unit_type VARCHAR, metric_name VARCHAR, value DOUBLE, ingest_ts TIMESTAMPTZ,"
                " kafka_partition INTEGER, kafka_offset BIGINT)"
            )
            con.executemany(
                "INSERT INTO t VALUES (?, CAST(? AS TIMESTAMPTZ), ?, ?, ?, ?,"
                " CAST(? AS TIMESTAMPTZ), 0, 0)",
                [
                    [
                        r["event_id"],
                        r["ts"],
                        r["unit_id"],
                        unit_type,
                        r["metric_name"],
                        r["value"],
                        r["ts"],
                    ]
                    for r in rs
                ],
            )
        con.table("t").write_parquet(str(d / f"{topic}.v1-0-0-{len(rs)}.parquet"))


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    root = tmp_path_factory.mktemp("stages")
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    write_topic(con, root, "exposures", EXPOSURES)
    write_topic(con, root, "metrics", METRICS_EV)
    write_topic(con, root, "exposures", [X("2026-01-10 12:00:00", "u7", "control")], sub="late")
    tmp = root / "exposures" / "date=2026-01-10" / "hour=10" / "exposures.v1-0-5-9.parquet.tmp"
    tmp.write_text("not parquet")
    return sqlengine.compute(root, [SPEC], RUN_DATE)


def q(run, sql: str) -> list[tuple]:
    return run.con.execute(sql).fetchall()


def test_statement_splitter_and_headers():
    assert sqlengine.statements("-- c; x\nSELECT 1;\nSELECT 2 -- tail\n;\n") == [
        "SELECT 1",
        "SELECT 2 -- tail",
    ]
    for name in sqlengine.STAGES:
        head = (sqlengine.SQL_DIR / name).read_text().split("\n\n")[0]
        assert head.startswith("-- Stage") and "In:" in head and "Out:" in head, name


def test_01_events_dedupe_prune_late_tmp(run):
    counts = dict((t, (r, d)) for t, r, d in q(run, "SELECT * FROM read_counts"))
    # 9 exposure rows read (the late/ file and the .tmp are not), one duplicate.
    assert counts["exposures"] == (9, 1)
    # The 2026-01-01 partition is outside [pre_start - 1 day, run date].
    assert counts["metrics"] == (10, 0)
    # The kept copy of the duplicate is the one ingested first.
    assert q(run, "SELECT kafka_offset FROM exposures WHERE event_id = 'dup'") == [(1,)]
    assert run.summary["read_dates"] == ["2026-01-07", "2026-01-20"]


def test_02_exposure_table(run):
    rows = q(
        run,
        "SELECT unit_id, variant, t0, t_conflict, entry_day, exit_day FROM exposure_table "
        "ORDER BY unit_id",
    )
    T = dt.datetime
    D = dt.date
    assert rows == [
        ("u1", "control", T(2026, 1, 10, 10), None, D(2026, 1, 10), None),
        ("u2", "treatment", T(2026, 1, 10, 12), T(2026, 1, 11, 8), D(2026, 1, 10), D(2026, 1, 11)),
        ("u3", "treatment", T(2026, 1, 11, 9), None, D(2026, 1, 11), None),
        # A tie at the first instant: the smaller key wins, and the unit is excluded from the start.
        ("u4", "control", T(2026, 1, 12), T(2026, 1, 12), D(2026, 1, 12), D(2026, 1, 12)),
    ]


def test_03_unit_metrics_change_days(run):
    rows = q(
        run,
        "SELECT unit_id, metric, day, y, b, included FROM unit_metrics "
        "WHERE metric IN ('sessions', 'ctr') ORDER BY unit_id, metric, day",
    )
    D = lambda d: dt.date(2026, 1, d)  # noqa: E731
    assert rows == [
        ("u1", "ctr", D(10), 1.0, 4.0, True),
        ("u1", "sessions", D(10), 2.0, 3.0, True),  # b = pre-period covariate
        ("u1", "sessions", D(12), 3.0, 3.0, True),
        ("u2", "sessions", D(10), 5.0, 0.0, True),
        ("u2", "sessions", D(11), 5.0, 0.0, False),  # exit day
        ("u2", "sessions", D(12), 6.0, 0.0, False),
        ("u3", "ctr", D(11), 0.0, 2.0, True),
        ("u3", "sessions", D(11), 1.0, 0.0, True),
    ]
    assert q(run, "SELECT unit_id FROM unit_pre") == [("u1",)]
    # Metrics the experiment needs: its own plus the mean metrics of their inputs.
    needed = q(run, "SELECT metric FROM analysis_metrics ORDER BY metric")
    assert [m for (m,) in needed] == ["clicks", "ctr", "impressions", "sessions"]


def _suff(run, variant, day, metric):
    (r,) = [
        r
        for r in run.suffstats
        if (r["variant"], r["as_of_date"].day, r["metric"]) == (variant, day, metric)
    ]
    return r


def test_04_suffstats(run):
    keys = ("n", "n_multi_variant", "n_no_pre", "sum_y", "sum_y2", "sum_x", "sum_x2", "sum_xy")
    pick = lambda r: tuple(r[k] for k in keys)  # noqa: E731
    assert pick(_suff(run, "control", 10, "sessions")) == (1, 0, 0, 2.0, 4.0, 3.0, 9.0, 6.0)
    assert pick(_suff(run, "control", 11, "sessions")) == (1, 0, 0, 2.0, 4.0, 3.0, 9.0, 6.0)
    # u1 has 3 sessions; u4 enters and leaves on 01-12.
    assert pick(_suff(run, "control", 12, "sessions")) == (1, 1, 0, 3.0, 9.0, 3.0, 9.0, 9.0)
    assert pick(_suff(run, "treatment", 10, "sessions")) == (1, 0, 1, 5.0, 25.0, 0.0, 0.0, 0.0)
    # u2 is excluded from 01-11 on; u3 joined.
    assert pick(_suff(run, "treatment", 11, "sessions")) == (1, 1, 1, 1.0, 1.0, 0.0, 0.0, 0.0)
    assert pick(_suff(run, "treatment", 12, "sessions")) == (1, 1, 1, 1.0, 1.0, 0.0, 0.0, 0.0)
    ratio = ("sum_y", "sum_y2", "sum_d", "sum_d2", "sum_yd", "sum_x")
    c = _suff(run, "control", 12, "ctr")
    assert tuple(c[k] for k in ratio) == (1.0, 1.0, 4.0, 16.0, 4.0, None)
    t = _suff(run, "treatment", 11, "ctr")
    assert tuple(t[k] for k in ratio) == (0.0, 0.0, 2.0, 4.0, 0.0, None)
    # Snapshot days run from the variant's first entry to the last day before the stop.
    days = {(r["variant"], r["as_of_date"].day) for r in run.suffstats}
    assert days == {(v, d) for v in ("control", "treatment") for d in (10, 11, 12)}


@pytest.fixture
def card():
    """Stage 5 alone, on hand-written suffstats."""
    con = sqlengine.connect()
    sqlengine.load_inputs(con, [SPEC], RUN_DATE)
    con.execute(
        "CREATE TABLE suffstats (experiment_id BIGINT, variant VARCHAR, metric VARCHAR,"
        " kind VARCHAR, as_of_date DATE, n BIGINT, n_multi_variant BIGINT, n_no_pre BIGINT,"
        " sum_y DOUBLE, sum_y2 DOUBLE, sum_x DOUBLE, sum_x2 DOUBLE, sum_xy DOUBLE,"
        " sum_d DOUBLE, sum_d2 DOUBLE, sum_yd DOUBLE)"
    )
    d = dt.date(2026, 1, 12)
    rows = [
        # sessions: control y = 1,2,3,4; treatment y = 1,2,3,4,5
        (1, "control", "sessions", "mean", d, 4, 0, 0, 10.0, 30.0, 0.0, 0.0, 0.0, None, None, None),
        (
            1,
            "treatment",
            "sessions",
            "mean",
            d,
            5,
            0,
            0,
            15.0,
            55.0,
            0.0,
            0.0,
            0.0,
            None,
            None,
            None,
        ),
        # ctr: control (y, d) = (2,4), (3,4), (4,8); treatment (1,2), (1,4), (2,4)
        (1, "control", "ctr", "ratio", d, 4, 0, 0, 9.0, 29.0, None, None, None, 16.0, 96.0, 52.0),
        (1, "treatment", "ctr", "ratio", d, 5, 0, 0, 4.0, 6.0, None, None, None, 10.0, 36.0, 14.0),
    ]
    con.executemany("INSERT INTO suffstats VALUES (" + ", ".join("?" * 16) + ")", rows)
    sqlengine.run_stage(con, "05_scorecard.sql", {})
    cur = con.execute("SELECT * FROM scorecard WHERE NOT is_control")
    names = [c[0] for c in cur.description]
    return {r[names.index("metric")]: dict(zip(names, r, strict=True)) for r in cur.fetchall()}


def test_05_welch_against_scipy(card):
    s = card["sessions"]
    ref = sps.ttest_ind_from_stats(
        3.0, math.sqrt(2.5), 5, 2.5, math.sqrt(5 / 3), 4, equal_var=False
    )
    assert s["mean"] == 3.0 and s["control_mean"] == 2.5
    assert s["abs_effect"] == 0.5
    assert s["se"] == pytest.approx(math.sqrt(2.5 / 5 + (5 / 3) / 4), rel=1e-15)
    v_t, v_c = 0.5, 5 / 12
    assert s["df"] == pytest.approx((v_t + v_c) ** 2 / (v_t**2 / 4 + v_c**2 / 3), rel=1e-15)
    assert s["stat"] == pytest.approx(ref.statistic, rel=1e-12)
    assert float(2 * sps.t(s["df"]).sf(s["stat"])) == pytest.approx(ref.pvalue, rel=1e-12)
    assert s["rel_effect"] == pytest.approx(0.2, rel=1e-15)
    assert s["rel_se"] == pytest.approx(math.sqrt(v_t / 2.5**2 + 9 * v_c / 2.5**4), rel=1e-15)
    # SRM: 4 vs 5 units, 50/50 -> E = 4.5, χ² = 2 · 0.5² / 4.5 = 1/9, df 1.
    assert s["srm_chi2"] == pytest.approx(1 / 9, rel=1e-15) and s["srm_df"] == 1


def test_05_delta_method_against_reference(card):
    r = card["ctr"]
    t = ratio_estimate(5, 4.0, 6.0, 10.0, 36.0, 14.0)
    c = ratio_estimate(4, 9.0, 29.0, 16.0, 96.0, 52.0)
    assert r["mean"] == t.ratio == 0.4 and r["control_mean"] == c.ratio == 9 / 16
    assert r["df"] is None  # normal inference for ratio metrics
    assert r["abs_effect"] == pytest.approx(0.4 - 9 / 16, rel=1e-15)
    assert r["se"] == pytest.approx(math.sqrt(t.var + c.var), rel=1e-14)
