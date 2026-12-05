"""Generative model with exact ground truth (docs/DESIGN.md §11, DECISIONS.md D23).

Time is measured in days relative to the experiment start (t = 0); the
pre-period is [-pre_days, 0) and the analysis window is [0, days).

Per user i (all draws seeded):
  propensity  lam_i ~ LogNormal(-s^2/2, s)          (mean 1)
  session rate r_i = sessions_per_day * lam_i        (per day)
  click prob   p_i ~ Beta(ctr*k, (1-ctr)*k), capped at 0.5
  arrival      a_i: pre-period users uniform in [-pre_days, 0), new users uniform in [0, days)
  first exposure t0_i: new users at arrival; pre-period users at the first visit
                 after the start, t0_i = Exponential(rate r_i). Exposed iff t0_i < days.

Sessions form a Poisson process: rate r_i on [a_i, min(t0_i, days)) and
r_i * S_i on [t0_i, days), where S_i is the product of the session-rate
factors of the variants the user is exposed to. Per session:
  impressions ~ Poisson(imp_mean * I_i)      clicks ~ Binomial(impressions, p_i * C_i)
  purchase ~ Bernoulli(purchase_prob)        revenue = LogNormal amount (mean revenue_mean) * R_i
  latency_ms = LogNormal(median, sigma) * L_i
where I, C, R, L are 1 before exposure and the products of the variants'
per-session factors after it.

Effects are configured per component (DECISIONS.md D23):
  sessions     session rate                   (= unit-level sessions sum)
  impressions  impressions per session
  clicks       clicks per impression          (= CTR)
  revenue      revenue per session
  latency_ms   latency per session
Because every effect is multiplicative and independent of the unit's other
layers, E[Y_i | variant] is known in closed form for every unit, and the true
effects in ground_truth.json are computed from those expectations.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from simulator.assign import ExperimentIds
from simulator.config import METRICS, SimConfig

US_PER_DAY = 86_400 * 1_000_000

# Metric codes for event arrays.
METRIC_CODE = {m: i for i, m in enumerate(METRICS)}
SESSIONS, IMPRESSIONS, CLICKS, REVENUE, LATENCY = range(len(METRICS))


@dataclass
class Users:
    n: int
    arrival: np.ndarray  # days
    lam: np.ndarray
    rate: np.ndarray  # sessions per day
    p_click: np.ndarray
    t0: np.ndarray  # days; first exposure opportunity
    exposed: np.ndarray  # bool: t0 < days


@dataclass
class Factors:
    """Per-experiment, per-variant multiplicative factors for each component.

    factor[k][metric] is an array over variant codes.
    """

    factor: list[dict[str, np.ndarray]]


def rngs(seed: int, n: int) -> list[np.random.Generator]:
    """Independent child generators, so components do not share streams."""
    return [np.random.default_rng(s) for s in np.random.SeedSequence(seed).spawn(n)]


def draw_users(cfg: SimConfig, rng: np.random.Generator) -> Users:
    b = cfg.behavior
    n = cfg.users
    pre = rng.random(n) < cfg.pre_existing_fraction
    arrival = np.where(pre, -cfg.pre_days * rng.random(n), cfg.days * rng.random(n))
    sigma = b.propensity_sigma
    lam = rng.lognormal(-(sigma**2) / 2, sigma, n)
    rate = b.sessions_per_day * lam
    k = b.ctr_concentration
    p_click = np.minimum(rng.beta(b.ctr * k, (1 - b.ctr) * k, n), 0.5)
    t0 = np.where(pre, rng.exponential(1.0 / rate), 0.0)
    t0 = np.where(pre, t0, arrival)
    return Users(
        n=n,
        arrival=arrival,
        lam=lam,
        rate=rate,
        p_click=p_click,
        t0=t0,
        exposed=t0 < cfg.days,
    )


def expected_sums(cfg: SimConfig, u: Users, idx: np.ndarray, f: dict[str, np.ndarray]):
    """E[unit-level sum over [t0, days)] per metric for units idx under per-unit
    component factors f (arrays aligned with idx)."""
    b = cfg.behavior
    window = np.maximum(cfg.days - u.t0[idx], 0.0)
    sess = u.rate[idx] * window * f["sessions"]
    imp = sess * b.impressions_per_session * f["impressions"]
    lat_mean = b.latency_ms_median * np.exp(b.latency_sigma**2 / 2)
    return {
        "sessions": sess,
        "impressions": imp,
        "clicks": imp * u.p_click[idx] * f["clicks"],
        "revenue": sess * b.purchase_prob * b.revenue_mean * f["revenue"],
        "latency_ms": sess * lat_mean * f["latency_ms"],
    }


# Ratio metrics reported in ground truth: name -> (numerator, denominator).
RATIOS = {"ctr": ("clicks", "impressions"), "latency_per_session": ("latency_ms", "sessions")}
# The natural estimand each component's effect is defined on (for absolute effects).
COMPONENT_ESTIMAND = {
    "sessions": ("sessions", None),
    "impressions": ("impressions", "sessions"),
    "clicks": ("clicks", "impressions"),
    "revenue": ("revenue", "sessions"),
    "latency_ms": ("latency_ms", "sessions"),
}


def unit_factors(factors: Factors, codes: np.ndarray, idx: np.ndarray, skip: int = -1):
    """Product over experiments (except `skip`) of each component factor for units idx.
    codes: (n_exp, n_users) variant codes, -1 = not in the experiment."""
    out = {m: np.ones(len(idx)) for m in METRICS}
    for k, fk in enumerate(factors.factor):
        if k == skip:
            continue
        c = codes[k, idx]
        inexp = c >= 0
        for m in METRICS:
            out[m] = out[m] * np.where(inexp, fk[m][np.maximum(c, 0)], 1.0)
    return out


def resolve_factors(
    cfg: SimConfig, ids: list[ExperimentIds], u: Users, codes: np.ndarray
) -> Factors:
    """Turn configured effects into multiplicative component factors.

    Relative effects map directly. Absolute effects are converted using the
    control-arm value of the component's estimand over the experiment's exposed
    units; since that value depends on other experiments' factors, iterate to a
    fixed point (a few rounds; factors are near 1)."""
    factors = Factors(factor=[{m: np.ones(len(x.variant_keys)) for m in METRICS} for x in ids])
    has_absolute = False
    for k, e in enumerate(cfg.experiments):
        for vkey, per_metric in e.effects.items():
            j = ids[k].variant_keys.index(vkey)
            for m, eff in per_metric.items():
                if eff.kind == "relative":
                    factors.factor[k][m][j] = 1.0 + eff.value
                else:
                    has_absolute = True
    for _ in range(20 if has_absolute else 0):
        prev = [{m: v.copy() for m, v in fk.items()} for fk in factors.factor]
        for k, e in enumerate(cfg.experiments):
            idx = np.flatnonzero((codes[k] >= 0) & u.exposed)
            if len(idx) == 0:
                continue
            base = expected_sums(cfg, u, idx, unit_factors(factors, codes, idx, skip=k))
            for vkey, per_metric in e.effects.items():
                j = ids[k].variant_keys.index(vkey)
                for m, eff in per_metric.items():
                    if eff.kind != "absolute":
                        continue
                    num, den = COMPONENT_ESTIMAND[m]
                    value = base[num].sum() / (base[den].sum() if den else len(idx))
                    factors.factor[k][m][j] = 1.0 + eff.value / value
                    if factors.factor[k][m][j] <= 0:
                        raise ValueError(f"{e.key}/{vkey}/{m}: absolute effect makes the mean <= 0")
        if all(
            np.allclose(a[m], b[m], rtol=1e-12)
            for a, b in zip(prev, factors.factor, strict=True)
            for m in METRICS
        ):
            break
    for k, fk in enumerate(factors.factor):
        if np.any(fk["clicks"] > 2.0):
            raise ValueError(f"{ids[k].key}: clicks factor > 2 would push click probability past 1")
    return factors


def true_effects(cfg, ids, u, codes, factors) -> list[dict]:
    """Exact effects per experiment and treatment variant, over the experiment's
    exposed units (the population analysis sees, before any fault injection)."""
    out = []
    for k, x in enumerate(ids):
        idx = np.flatnonzero((codes[k] >= 0) & u.exposed)
        others = unit_factors(factors, codes, idx, skip=k)
        per_arm = {}
        for j in range(len(x.variant_keys)):
            f = {m: others[m] * factors.factor[k][m][j] for m in METRICS}
            per_arm[j] = expected_sums(cfg, u, idx, f)
        ctrl = per_arm[x.control]
        n = max(len(idx), 1)
        variants = {}
        for j, vkey in enumerate(x.variant_keys):
            if j == x.control:
                continue
            arm = per_arm[j]
            eff = {}
            for m in METRICS:
                cm, tm = ctrl[m].sum() / n, arm[m].sum() / n
                eff[m] = {
                    "control_mean": cm,
                    "variant_mean": tm,
                    "absolute": tm - cm,
                    "relative": tm / cm - 1 if cm else None,
                }
            for name, (num, den) in RATIOS.items():
                rc = ctrl[num].sum() / ctrl[den].sum()
                rt = arm[num].sum() / arm[den].sum()
                eff[name] = {
                    "control_mean": rc,
                    "variant_mean": rt,
                    "absolute": rt - rc,
                    "relative": rt / rc - 1,
                }
            variants[vkey] = eff
        out.append(variants)
    return out


@dataclass
class Sessions:
    user: np.ndarray  # int64 user index
    t: np.ndarray  # days
    treated: np.ndarray  # bool: after the user's first exposure


def draw_sessions(
    cfg: SimConfig, u: Users, s_factor: np.ndarray, rng: np.random.Generator
) -> Sessions:
    end = float(cfg.days)
    a_len = np.maximum(np.minimum(u.t0, end) - u.arrival, 0.0)
    b_len = np.where(u.exposed, end - u.t0, 0.0)
    n_a = rng.poisson(u.rate * a_len)
    n_b = rng.poisson(u.rate * s_factor * b_len)
    users = np.arange(u.n)
    ua = np.repeat(users, n_a)
    ub = np.repeat(users, n_b)
    ta = u.arrival[ua] + rng.random(len(ua)) * a_len[ua]
    tb = u.t0[ub] + rng.random(len(ub)) * b_len[ub]
    user = np.concatenate([ua, ub])
    t = np.concatenate([ta, tb])
    treated = np.concatenate([np.zeros(len(ua), bool), np.ones(len(ub), bool)])
    order = np.lexsort((t, user))
    return Sessions(user=user[order], t=t[order], treated=treated[order])


@dataclass
class MetricEvents:
    user: np.ndarray
    metric: np.ndarray  # int8 code
    value: np.ndarray  # float64
    t: np.ndarray  # days


def draw_metrics(
    cfg: SimConfig, u: Users, s: Sessions, uf: dict[str, np.ndarray], rng
) -> MetricEvents:
    b = cfg.behavior
    tr = s.treated

    def per_session(m):
        return np.where(tr, uf[m][s.user], 1.0)

    n = len(s.user)
    imps = rng.poisson(b.impressions_per_session * per_session("impressions"))
    clicks = rng.binomial(imps, np.minimum(u.p_click[s.user] * per_session("clicks"), 1.0))
    purchase = rng.random(n) < b.purchase_prob
    mu = np.log(b.revenue_mean) - b.revenue_sigma**2 / 2
    amount = rng.lognormal(mu, b.revenue_sigma, n) * per_session("revenue")
    latency = rng.lognormal(np.log(b.latency_ms_median), b.latency_sigma, n) * per_session(
        "latency_ms"
    )

    parts = [
        (np.ones(n, bool), SESSIONS, np.ones(n)),
        (imps > 0, IMPRESSIONS, imps.astype(np.float64)),
        (clicks > 0, CLICKS, clicks.astype(np.float64)),
        (purchase, REVENUE, np.round(amount, 2)),
        (np.ones(n, bool), LATENCY, np.round(latency, 1)),
    ]
    users, codes, values, times = [], [], [], []
    for mask, code, val in parts:
        users.append(s.user[mask])
        codes.append(np.full(mask.sum(), code, np.int8))
        values.append(val[mask])
        times.append(s.t[mask])
    return MetricEvents(
        user=np.concatenate(users),
        metric=np.concatenate(codes),
        value=np.concatenate(values),
        t=np.concatenate(times),
    )
