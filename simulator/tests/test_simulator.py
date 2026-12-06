"""Simulator tests: config validation, assignment through the Go SDK (checked
against an independent Python bucketing), determinism, recovery of the
configured effects, and fault injection counts."""

from __future__ import annotations

import datetime as dt
import json
import subprocess

import numpy as np
import pytest
import xxhash
from scipy import stats

from simulator import __main__ as cli
from simulator import gobin
from simulator.assign import split_ranges
from simulator.config import ConfigError, from_dict
from simulator.model import US_PER_DAY
from simulator.simulate import digest, simulate


def base_config(**over) -> dict:
    d = {
        "seed": 7,
        "users": 3000,
        "start": "2026-11-16T00:00:00Z",
        "days": 14,
        "pre_days": 14,
        "experiments": [
            {
                "key": "a",
                "layer": "l1",
                "allocation": [[0, 5000]],
                "variants": [
                    {"key": "control", "weight": 0.5, "control": True},
                    {"key": "treatment", "weight": 0.5},
                ],
                "effects": {
                    "treatment": {
                        "sessions": 0.10,
                        "clicks": 0.10,
                        "revenue": 0.20,
                        "latency_ms": {"value": 30.0, "kind": "absolute"},
                    }
                },
            },
            {
                "key": "b",
                "layer": "l1",
                "allocation": [[5000, 10000]],
                "variants": [
                    {"key": "control", "weight": 0.5, "control": True},
                    {"key": "treatment", "weight": 0.5},
                ],
            },
            {
                "key": "c",
                "layer": "l2",
                "variants": [
                    {"key": "control", "weight": 0.2, "control": True},
                    {"key": "v1", "weight": 0.3},
                    {"key": "v2", "weight": 0.5},
                ],
                "effects": {
                    "v1": {"impressions": -0.08},
                    "v2": {"sessions": {"value": 0.5, "kind": "absolute"}},
                },
            },
        ],
    }
    d.update(over)
    return d


@pytest.fixture(scope="module")
def big(tmp_path_factory):
    cfg = from_dict(base_config(users=80_000))
    return simulate(cfg, tmp_path_factory.mktemp("big"))


# ---- config ----


@pytest.mark.parametrize(
    "mutate, msg",
    [
        (lambda d: d["experiments"][0]["variants"][1].update(weight=0.6), "sum to 1"),
        (lambda d: d["experiments"][1].update(allocation=[[4000, 10000]]), "overlap"),
        (lambda d: d["experiments"][0]["effects"]["treatment"].update(ctr=0.1), "unknown metric"),
        (lambda d: d["experiments"][0]["effects"].update(control={"sessions": 0.1}), "control"),
        (lambda d: d["experiments"][0]["variants"][0].update(control=False), "exactly one control"),
        (lambda d: d.update(start="2026-11-16T00:30:00Z"), "hour boundary"),
        (lambda d: d.update(faults={"late_rate": 1.5}), "late_rate"),
        (lambda d: d.update(faults={"drop_mode": "heavy"}), "drop_mode"),
        (lambda d: d.update(faults={"outage_hours": 3.0}), "needs faults.outage_start"),
        (lambda d: d.update(faults={"outage_start": "2026-11-20", "outage_hours": 1}), "timezone"),
        (lambda d: d.update(faults={"schema_drift_date": "11/20/2026"}), "schema_drift_date"),
    ],
)
def test_config_validation(mutate, msg):
    d = base_config()
    mutate(d)
    with pytest.raises(ConfigError, match=msg):
        from_dict(d)


def test_split_ranges():
    assert split_ranges([0.5, 0.5]) == [(0, 5000), (5000, 10000)]
    assert split_ranges([0.34, 0.33, 0.33]) == [(0, 3400), (3400, 6700), (6700, 10000)]
    with pytest.raises(ValueError):
        split_ranges([0.99999, 0.00001])


# ---- assignment ----


def test_assignment_matches_independent_bucketing(big):
    """The Go SDK's assignments equal a from-the-spec Python evaluation (DESIGN.md §4)."""
    rng = np.random.default_rng(0)
    users = rng.choice(big.users.n, 5000, replace=False)
    for k, x in enumerate(big.ids):
        layer = next(lay for lay in big.snapshot["layers"] if int(lay["id"]) == x.layer_id)
        exp = next(e for e in layer["experiments"] if int(e["id"]) == x.experiment_id)
        for i in users.tolist():
            uid = big.unit_id(i)
            lb = xxhash.xxh64_intdigest(f"{layer['salt']}:{uid}".encode()) % 10_000
            want = -1
            if any(r["start"] <= lb < r["end"] for r in exp["allocation"]):
                eb = xxhash.xxh64_intdigest(f"{exp['salt']}:{uid}".encode()) % 10_000
                want = next(
                    j
                    for j, v in enumerate(exp["variants"])
                    if v["split"]["start"] <= eb < v["split"]["end"]
                )
            assert big.codes[k, i] == want, (x.key, uid)


def test_layers_exclusive_and_splits_match_weights(big):
    a, b, c = big.codes
    assert not np.any((a >= 0) & (b >= 0)), "experiments in one layer must be mutually exclusive"
    assert abs(np.mean(a >= 0) - 0.5) < 0.01 and abs(np.mean(b >= 0) - 0.5) < 0.01
    counts = np.bincount(c[c >= 0], minlength=3)
    p = stats.chisquare(counts, counts.sum() * np.array([0.2, 0.3, 0.5])).pvalue
    assert p > 0.001, counts


# ---- determinism ----


def test_same_seed_same_output(tmp_path):
    cfg = from_dict(base_config(faults={"duplicate_rate": 0.02, "late_rate": 0.02}))
    d1 = digest(simulate(cfg, tmp_path / "a"))
    d2 = digest(simulate(cfg, tmp_path / "b"))
    d3 = digest(simulate(cfg.with_overrides(seed=8), tmp_path / "c"))
    assert d1 == d2
    assert d1 != d3


# ---- effects ----


def unit_sums(res, k):
    """Per exposed unit of experiment k: variant code and unit-level sums over
    [first exposure, end) for every metric (computed from the event stream)."""
    e, m = res.exposures, res.metrics
    sel = e.a == k
    users = e.user[sel]
    n = res.users.n
    t0 = np.full(n, np.iinfo(np.int64).max)
    np.minimum.at(t0, users, e.ts_us[sel])
    variant = np.full(n, -1)
    variant[users] = e.b[sel]
    end_us = res.cfg.start_us + res.cfg.days * US_PER_DAY
    in_window = (m.ts_us >= t0[m.user]) & (m.ts_us < end_us)
    exposed = np.flatnonzero(variant >= 0)
    sums = {}
    for code, name in enumerate(("sessions", "impressions", "clicks", "revenue", "latency_ms")):
        mask = in_window & (m.a == code)
        sums[name] = np.bincount(m.user[mask], weights=m.b[mask], minlength=n)[exposed]
    return variant[exposed], sums


def rel_lift_se(yt, yc):
    mt, mc = yt.mean(), yc.mean()
    var = yt.var(ddof=1) / (len(yt) * mc**2) + mt**2 * yc.var(ddof=1) / (len(yc) * mc**4)
    return mt / mc - 1, np.sqrt(var)


def ratio_and_var(y, x):
    """Delta-method ratio of means and its variance (DESIGN.md §9)."""
    n, mx, my = len(x), x.mean(), y.mean()
    r = my / mx
    cov = np.cov(y, x, ddof=1)
    return r, (cov[0, 0] - 2 * r * cov[0, 1] + r**2 * cov[1, 1]) / (n * mx**2)


def test_configured_effects_are_recovered(big):
    """Observed lifts match ground-truth effects within 4.5 standard errors,
    for every experiment, treatment variant, sum metric and ratio metric."""
    checked = 0
    for k, exp in enumerate(big.ground_truth["experiments"]):
        variant, sums = unit_sums(big, k)
        ctrl = big.ids[k].control
        for j, vkey in enumerate(big.ids[k].variant_keys):
            if j == ctrl:
                continue
            truth = exp["true_effects"][vkey]
            t, c = variant == j, variant == ctrl
            for metric, y in sums.items():
                lift, se = rel_lift_se(y[t], y[c])
                assert abs(lift - truth[metric]["relative"]) < 4.5 * se, (
                    exp["key"],
                    vkey,
                    metric,
                    lift,
                    truth[metric],
                )
                checked += 1
            for name, (num, den) in {
                "ctr": ("clicks", "impressions"),
                "latency_per_session": ("latency_ms", "sessions"),
            }.items():
                rt, vt = ratio_and_var(sums[num][t], sums[den][t])
                rc, vc = ratio_and_var(sums[num][c], sums[den][c])
                lift = rt / rc - 1
                se = (rt / rc) * np.sqrt(vt / rt**2 + vc / rc**2)
                assert abs(lift - truth[name]["relative"]) < 4.5 * se, (
                    exp["key"],
                    vkey,
                    name,
                    lift,
                    truth[name],
                )
                checked += 1
    assert checked == 4 * 7


def test_effect_definitions(big):
    """Configured values map to the documented estimands exactly."""
    gt = {e["key"]: e["true_effects"] for e in big.ground_truth["experiments"]}
    a = gt["a"]["treatment"]
    assert a["sessions"]["relative"] == pytest.approx(0.10)
    assert a["ctr"]["relative"] == pytest.approx(0.10)
    assert a["clicks"]["relative"] == pytest.approx(1.1 * 1.1 - 1)  # more sessions and higher CTR
    assert a["revenue"]["relative"] == pytest.approx(1.1 * 1.2 - 1)  # per session x sessions
    assert a["latency_per_session"]["absolute"] == pytest.approx(30.0)
    assert gt["c"]["v1"]["impressions"]["relative"] == pytest.approx(-0.08)
    assert gt["c"]["v1"]["ctr"]["relative"] == pytest.approx(0.0, abs=1e-12)
    assert gt["c"]["v2"]["sessions"]["absolute"] == pytest.approx(0.5)
    assert all(
        v["relative"] == pytest.approx(0.0, abs=1e-12) for v in gt["b"]["treatment"].values()
    )


def test_pre_period_predicts_outcome(big):
    """CUPED premise: pre-period sessions correlate with in-experiment sessions."""
    variant, sums = unit_sums(big, 2)
    m = big.metrics
    start = big.cfg.start_us
    pre = np.bincount(m.user[(m.a == 0) & (m.ts_us < start)], minlength=big.users.n)
    exposed_users = np.flatnonzero(
        np.isin(np.arange(big.users.n), big.exposures.user[big.exposures.a == 2])
    )
    rho = np.corrcoef(pre[exposed_users], sums["sessions"])[0, 1]
    assert rho > 0.4, rho


def test_arrivals_and_exposure_window(big):
    u = big.users
    assert np.all(u.arrival >= -big.cfg.pre_days) and np.all(u.arrival < big.cfg.days)
    new = u.arrival >= 0
    assert np.all(u.t0[new] == u.arrival[new]), "new users are exposed on arrival"
    e = big.exposures
    end_us = big.cfg.start_us + big.cfg.days * US_PER_DAY
    assert np.all((e.ts_us >= big.cfg.start_us) & (e.ts_us < end_us))
    first_exposure_days = (e.ts_us - big.cfg.start_us) / US_PER_DAY
    assert np.percentile(first_exposure_days, 90) > 3, (
        "first exposures must be spread over the window"
    )


# ---- faults ----


def event_keys(t):
    return t.id_hi.astype(object) * (2**63) + t.id_lo.astype(object)


def test_faults_counts(tmp_path):
    f = {"drop_treatment_exposures": 0.1, "duplicate_rate": 0.05, "late_rate": 0.05}
    res = simulate(from_dict(base_config(users=20_000, faults=f)), tmp_path)
    gt = res.ground_truth
    lateness_us = int(res.cfg.lateness_hours * 3600e6)
    for table, topic in ((res.exposures, "exposures.v1"), (res.metrics, "metrics.v1")):
        d = gt["delivery"][topic]
        keys = event_keys(table)
        assert len(keys) - len(set(keys.tolist())) == d["duplicates"]
        assert (
            int(((table.arrival_us - table.ts_us) > lateness_us).sum()) == d["late_beyond_window"]
        )
        assert np.all(table.arrival_us >= table.ts_us), "no event arrives before it happened"
        n = d["events"] - d["duplicates"]
        assert abs(d["duplicates"] / n - 0.05) < 5 * np.sqrt(0.05 * 0.95 / n)
        assert abs(d["late_delayed"] / d["events"] - 0.05) < 5 * np.sqrt(0.05 * 0.95 / d["events"])
        # Delay ~ U(0, 2 x lateness): about half of the delayed events are beyond the window.
        assert 0.4 < d["late_beyond_window"] / d["late_delayed"] < 0.6
    # Drops hit only non-control variants, at the configured rate.
    e = res.exposures
    uniq = np.unique(np.stack([e.user, e.a, e.b]), axis=1)
    for k, exp in enumerate(gt["experiments"]):
        ctrl = res.ids[k].control
        observed = {
            j: int(((uniq[1] == k) & (uniq[2] == j)).sum())
            for j in range(len(res.ids[k].variant_keys))
        }
        assert observed[ctrl] == exp["exposed_units"][exp["control"]], (
            "control exposures are never dropped"
        )
        treated = sum(v for j, v in observed.items() if j != ctrl)
        dropped = exp["dropped_exposures"]
        assert treated + dropped == sum(
            v for key, v in exp["exposed_units"].items() if key != exp["control"]
        )
        n = treated + dropped
        assert abs(dropped / n - 0.1) < 5 * np.sqrt(0.09 / n)


def test_per_experiment_drop_rate(tmp_path):
    cfg = base_config(users=20_000)
    cfg["experiments"][1]["drop_treatment_exposures"] = 0.2  # only "b" has the logging bug
    gt = simulate(from_dict(cfg), tmp_path).ground_truth
    by_key = {e["key"]: e for e in gt["experiments"]}
    assert by_key["a"]["dropped_exposures"] == 0 and by_key["c"]["dropped_exposures"] == 0
    b = by_key["b"]
    n = sum(v for k, v in b["exposed_units"].items() if k != b["control"])
    assert abs(b["dropped_exposures"] / n - 0.2) < 5 * np.sqrt(0.16 / n)
    # A per-experiment rate overrides the global one, including 0.
    cfg["faults"] = {"drop_treatment_exposures": 0.1}
    cfg["experiments"][1]["drop_treatment_exposures"] = 0.0
    gt = simulate(from_dict(cfg), tmp_path / "g").ground_truth
    by_key = {e["key"]: e for e in gt["experiments"]}
    assert by_key["b"]["dropped_exposures"] == 0 and by_key["a"]["dropped_exposures"] > 0
    with pytest.raises(ConfigError, match="drop_treatment_exposures"):
        cfg["experiments"][1]["drop_treatment_exposures"] = 1.5
        from_dict(cfg)


def test_outage_loses_events_arriving_in_window(tmp_path):
    f = {"duplicate_rate": 0.05, "late_rate": 0.05}
    full = simulate(from_dict(base_config(users=5000, faults=f)), tmp_path / "a")
    start = "2026-11-20T06:00:00Z"
    f_out = dict(f, outage_start=start, outage_hours=12.0)
    cut = simulate(from_dict(base_config(users=5000, faults=f_out)), tmp_path / "b")
    lo = int(dt.datetime.fromisoformat(start).timestamp()) * 1_000_000
    hi = lo + 12 * 3600 * 1_000_000
    for topic, a, b in (
        ("exposures.v1", full.exposures, cut.exposures),
        ("metrics.v1", full.metrics, cut.metrics),
    ):
        inside = (a.arrival_us >= lo) & (a.arrival_us < hi)
        assert inside.sum() > 0
        assert not ((b.arrival_us >= lo) & (b.arrival_us < hi)).any()
        # Same seed: the output is exactly the full stream minus the window.
        np.testing.assert_array_equal(b.arrival_us, a.arrival_us[~inside])
        np.testing.assert_array_equal(b.id_lo, a.id_lo[~inside])
        d = cut.ground_truth["delivery"][topic]
        assert d["lost_in_outage"] == int(inside.sum())
        assert d["events"] == len(b.user)
        keys = event_keys(b)
        assert len(keys) - len(set(keys.tolist())) == d["duplicates"]


def test_cross_variant_units(tmp_path):
    res = simulate(
        from_dict(base_config(users=20_000, faults={"cross_variant_units": 0.01})), tmp_path
    )
    e = res.exposures
    for k, exp in enumerate(res.ground_truth["experiments"]):
        sel = e.a == k
        pairs = np.unique(np.stack([e.user[sel], e.b[sel]]), axis=1)
        users, counts = np.unique(pairs[0], return_counts=True)
        assert int((counts > 1).sum()) == exp["cross_variant_units"]
        n = sum(exp["exposed_units"].values())
        assert abs(exp["cross_variant_units"] / n - 0.01) < 5 * np.sqrt(0.0099 / n)


# ---- CLI ----


def test_cli_parquet_mode_matches_ground_truth(tmp_path):
    """Direct-Parquet mode writes exactly what ground truth says (checked by pqcheck)."""
    cfg_path = tmp_path / "c.toml"
    cfg_path.write_text(
        'seed = 3\nusers = 2000\nstart = "2026-11-16T00:00:00Z"\ndays = 7\npre_days = 7\n'
        "[faults]\nduplicate_rate = 0.02\nlate_rate = 0.02\n"
        '[[experiments]]\nkey = "x"\nlayer = "l"\n'
        'variants = [{key = "control", weight = 0.5, control = true}, {key = "t", weight = 0.5}]\n'
    )
    out = tmp_path / "run"
    assert cli.main(["--config", str(cfg_path), "--mode", "parquet", "--out", str(out)]) == 0
    gt = json.loads((out / "ground_truth.json").read_text())
    assert gt["seed"] == 3 and gt["config"]["users"] == 2000
    assert (out / "snapshot.json").exists()
    # The registry the analysis reads: ids and weights match the snapshot, no ground truth.
    from analysis import spec as analysis_spec

    (x,) = analysis_spec.load(out / "experiments.json")
    assert (x.key, x.control, x.pre_days) == ("x", "control", 7)
    assert [v.weight for v in x.variants] == [0.5, 0.5]
    assert x.experiment_id == gt["experiments"][0]["experiment_id"]
    assert x.stopped_at - x.started_at == dt.timedelta(days=7)
    assert "true_effects" not in (out / "experiments.json").read_text()
    check = subprocess.run(
        [
            str(gobin.binary("pqcheck")),
            "-data",
            str(out / "data"),
            "-ground-truth",
            str(out / "ground_truth.json"),
        ],
        capture_output=True,
        text=True,
    )
    assert check.returncode == 0, check.stdout + check.stderr
    assert json.loads(check.stdout)["ok"]


def test_cli_two_pass_delivery_equals_one_pass(tmp_path):
    """--arrived-before / --arrived-from split one run into two deliveries into one tree
    (what the sink had written by T, then what arrived later): together they are exactly
    the run, checked by pqcheck against the full ground truth."""
    cfg_path = tmp_path / "c.toml"
    cfg_path.write_text(
        'seed = 4\nusers = 1500\nstart = "2026-11-16T00:00:00Z"\ndays = 5\npre_days = 3\n'
        "[faults]\nduplicate_rate = 0.02\nlate_rate = 0.05\n"
        '[[experiments]]\nkey = "x"\nlayer = "l"\n'
        'variants = [{key = "control", weight = 0.5, control = true}, {key = "t", weight = 0.5}]\n'
    )
    out = tmp_path / "run"
    base = ["--config", str(cfg_path), "--mode", "parquet", "--out", str(out)]
    t = "2026-11-19T00:00:00Z"
    assert cli.main([*base, "--arrived-before", t]) == 0
    first = sorted(p.name for p in (out / "data").rglob("*.parquet"))
    assert cli.main([*base, "--arrived-from", t, "--first-offset", "1000000000"]) == 0
    both = sorted(p.name for p in (out / "data").rglob("*.parquet"))
    assert set(first) < set(both)  # the second pass only adds files
    check = subprocess.run(
        [
            str(gobin.binary("pqcheck")),
            "-data",
            str(out / "data"),
            "-ground-truth",
            str(out / "ground_truth.json"),
        ],
        capture_output=True,
        text=True,
    )
    assert check.returncode == 0, check.stdout + check.stderr


def test_cli_overrides(tmp_path):
    cfg_path = tmp_path / "c.toml"
    cfg_path.write_text(
        'seed = 3\nusers = 500\nstart = "2026-11-16T00:00:00Z"\ndays = 3\npre_days = 0\n'
        '[[experiments]]\nkey = "x"\nlayer = "l"\n'
        'variants = [{key = "control", weight = 0.5, control = true}, {key = "t", weight = 0.5}]\n'
    )
    out = tmp_path / "run"
    cli.main(
        [
            "--config",
            str(cfg_path),
            "--mode",
            "tsv",
            "--out",
            str(out),
            "--seed",
            "9",
            "--users",
            "300",
            "--drop-treatment-exposures",
            "0.02",
            "--drop-mode",
            "light_users",
            "--late-rate",
            "0.01",
        ]
    )
    gt = json.loads((out / "ground_truth.json").read_text())
    assert gt["seed"] == 9 and gt["users"] == 300
    assert gt["config"]["faults"]["drop_treatment_exposures"] == 0.02
    assert gt["config"]["faults"]["drop_mode"] == "light_users"
    lines = (out / "events.tsv").read_text().splitlines()
    assert len(lines) == sum(d["events"] for d in gt["delivery"].values())
    assert all(line.split("\t")[0] in ("E", "M") for line in lines)


def test_generator_matches_closed_form_expectations(big):
    """Tight check that ground truth describes the generator: per unit, the
    observed sum minus its closed-form conditional expectation E[Y_i | latents,
    actual variants] averages to zero in every (experiment, variant, metric)
    cell. Between-unit (propensity) variance is removed, so this is far tighter
    than the lift test above: one standard error is about 0.25% of the mean for
    sessions/impressions/latency, 0.5% for clicks and 2% for revenue (80k
    users), and every cell must be within 5 of them."""
    from simulator.model import expected_sums, unit_factors

    u = big.users
    exp_codes = np.where(u.exposed[None, :], big.codes, -1)
    for k, x in enumerate(big.ids):
        variant, sums = unit_sums(big, k)
        idx = np.flatnonzero((big.codes[k] >= 0) & u.exposed)  # same order as unit_sums
        expect = expected_sums(big.cfg, u, idx, unit_factors(big.factors, exp_codes, idx))
        for j, vkey in enumerate(x.variant_keys):
            arm = variant == j
            for metric, y in sums.items():
                resid = y[arm] - expect[metric][arm]
                z = resid.mean() / (resid.std(ddof=1) / np.sqrt(arm.sum()))
                rel_bias = resid.mean() / expect[metric][arm].mean()
                assert abs(z) < 5, (x.key, vkey, metric, z, rel_bias)


def test_realtime_translates_flags_to_livesim():
    from simulator.__main__ import realtime_command

    cmd = realtime_command(
        [
            "--realtime",
            "--experiments",
            "a,b",
            "--speed",
            "10",
            "--fault-start-after",
            "15m",
            "--treatment-error-rate",
            "0.05",
            "--drop-treatment-exposures",
            "0.02",
            "--control-degrade",
            "0.08",
        ]
    )
    assert cmd[0].endswith("livesim")
    args = dict(zip(cmd[1::2], cmd[2::2], strict=True))
    assert args == {
        "-experiments": "a,b",
        "-speed": "10.0",
        "-fault-start-after": "15m",
        "-treatment-error-rate": "0.05",
        "-control-degrade": "0.08",
        "-drop-treatment-exposures": "0.02",
    }


def test_realtime_requires_experiments():
    import pytest

    from simulator.__main__ import realtime_command

    with pytest.raises(SystemExit):
        realtime_command(["--realtime"])
