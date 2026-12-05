"""Simulation config: loaded from TOML, validated, serializable to ground truth."""

from __future__ import annotations

import dataclasses
import datetime as dt
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

NUM_BUCKETS = 10_000

# Unit-level sum metrics the simulator emits. Effects are configured on these.
METRICS = ("sessions", "impressions", "clicks", "revenue", "latency_ms")
DROP_MODES = ("uniform", "light_users")


@dataclass(frozen=True)
class Variant:
    key: str
    weight: float
    is_control: bool = False


@dataclass(frozen=True)
class Effect:
    """True effect of one variant on one metric's unit-level sum.

    kind "relative": E[Y | variant] = (1 + value) * E[Y | control].
    kind "absolute": E[Y | variant] = E[Y | control] + value, where E[Y | control]
    is the control-arm expectation over the experiment's exposed units.
    """

    value: float
    kind: str = "relative"


@dataclass(frozen=True)
class Experiment:
    key: str
    layer: str
    variants: tuple[Variant, ...]
    # Layer bucket ranges [start, end) owned by the experiment.
    allocation: tuple[tuple[int, int], ...] = ((0, NUM_BUCKETS),)
    # effects[variant_key][metric] -> Effect. Missing entries mean no effect.
    effects: dict[str, dict[str, Effect]] = field(default_factory=dict)
    # Passed through to experiments.json for the analysis (validated there):
    # primary_metric, guardrails.
    analysis: dict = field(default_factory=dict)
    # Per-experiment override of faults.drop_treatment_exposures (None: use the
    # global rate). Lets one experiment have an exposure-logging bug (SRM)
    # while the others in the same run are clean (phase 6 dashboard data).
    drop_treatment_exposures: float | None = None


@dataclass(frozen=True)
class Behavior:
    sessions_per_day: float = 0.8  # mean over users (propensity has mean 1)
    propensity_sigma: float = 0.9  # lognormal sigma of the per-user propensity
    impressions_per_session: float = 8.0
    ctr: float = 0.05  # mean per-user click probability per impression
    ctr_concentration: float = 40.0  # Beta(ctr*k, (1-ctr)*k)
    purchase_prob: float = 0.03  # per session
    revenue_mean: float = 40.0  # mean purchase amount
    revenue_sigma: float = 1.0  # lognormal sigma of purchase amounts
    latency_ms_median: float = 250.0
    latency_sigma: float = 0.35


@dataclass(frozen=True)
class Faults:
    """Fault injection for the validation suite (phase 4)."""

    drop_treatment_exposures: float = 0.0  # P(drop) for each non-control exposure
    # How dropped exposures are chosen: "uniform" (missing at random) or
    # "light_users" (P(drop) proportional to 1/propensity, scaled so the mean
    # over treatment exposures is drop_treatment_exposures; capped at 1). The
    # second mimics a treatment whose exposure log is lost on short visits.
    drop_mode: str = "uniform"
    duplicate_rate: float = 0.0  # P(an event is delivered twice, same event_id)
    late_rate: float = 0.0  # P(an event arrives late: delay ~ U(0, 2 x lateness))
    cross_variant_units: float = 0.0  # share of exposed units also exposed to another variant
    # Pipeline outage (phase 5 data-quality checks): every event whose arrival
    # time falls in [outage_start, outage_start + outage_hours) is lost.
    outage_start: str | None = None  # ISO 8601 with offset, e.g. "2026-03-10T00:00:00Z"
    outage_hours: float = 0.0
    # Schema drift (phase 5): in --mode parquet, one extra exposures file in
    # this date's partition written by a "legacy writer" whose unit column is
    # named user_id instead of unit_id.
    schema_drift_date: str | None = None  # YYYY-MM-DD

    def outage_window_us(self) -> tuple[int, int] | None:
        if not self.outage_start or self.outage_hours <= 0:
            return None
        start = int(_parse_time(self.outage_start).timestamp()) * 1_000_000
        return start, start + int(self.outage_hours * 3600 * 1_000_000)


@dataclass(frozen=True)
class SimConfig:
    seed: int
    users: int
    start: dt.datetime  # experiment start (UTC); pre-period is before it
    days: int  # experiment length in days
    pre_days: int  # pre-period length in days (CUPED covariate window)
    experiments: tuple[Experiment, ...]
    pre_existing_fraction: float = 0.6  # users who arrive during the pre-period
    lateness_hours: float = 48.0  # must match the sink's -lateness
    config_version: int = 1
    behavior: Behavior = Behavior()
    faults: Faults = Faults()

    @property
    def start_us(self) -> int:
        return int(self.start.timestamp()) * 1_000_000

    def with_overrides(self, **kw) -> SimConfig:
        return dataclasses.replace(self, **kw)

    def to_json(self) -> dict:
        def conv(o):
            if isinstance(o, dt.datetime):
                return o.strftime("%Y-%m-%dT%H:%M:%SZ")
            if dataclasses.is_dataclass(o):
                return {f.name: conv(getattr(o, f.name)) for f in dataclasses.fields(o)}
            if isinstance(o, dict):
                return {k: conv(v) for k, v in o.items()}
            if isinstance(o, tuple | list):
                return [conv(v) for v in o]
            return o

        return conv(self)


class ConfigError(ValueError):
    pass


def _parse_time(s: str) -> dt.datetime:
    t = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ConfigError(f"start must include a timezone: {s!r}")
    return t.astimezone(dt.UTC)


def _experiment(d: dict) -> Experiment:
    variants = tuple(
        Variant(key=v["key"], weight=float(v["weight"]), is_control=bool(v.get("control", False)))
        for v in d["variants"]
    )
    effects: dict[str, dict[str, Effect]] = {}
    for vkey, per_metric in d.get("effects", {}).items():
        effects[vkey] = {}
        for metric, spec in per_metric.items():
            if isinstance(spec, int | float):
                effects[vkey][metric] = Effect(float(spec))
            else:
                effects[vkey][metric] = Effect(float(spec["value"]), spec.get("kind", "relative"))
    alloc = tuple((int(a), int(b)) for a, b in d.get("allocation", [[0, NUM_BUCKETS]]))
    analysis = {k: d[k] for k in ("primary_metric", "guardrails") if k in d}
    return Experiment(
        key=d["key"],
        layer=d["layer"],
        variants=variants,
        allocation=alloc,
        effects=effects,
        analysis=analysis,
        drop_treatment_exposures=(
            float(d["drop_treatment_exposures"]) if "drop_treatment_exposures" in d else None
        ),
    )


def from_dict(d: dict) -> SimConfig:
    cfg = SimConfig(
        seed=int(d["seed"]),
        users=int(d["users"]),
        start=_parse_time(d["start"]),
        days=int(d["days"]),
        pre_days=int(d.get("pre_days", 14)),
        experiments=tuple(_experiment(e) for e in d["experiments"]),
        pre_existing_fraction=float(d.get("pre_existing_fraction", 0.6)),
        lateness_hours=float(d.get("lateness_hours", 48.0)),
        config_version=int(d.get("config_version", 1)),
        behavior=Behavior(**d.get("behavior", {})),
        faults=Faults(**d.get("faults", {})),
    )
    validate(cfg)
    return cfg


def load(path: str | Path) -> SimConfig:
    with open(path, "rb") as f:
        return from_dict(tomllib.load(f))


def validate(cfg: SimConfig) -> None:
    if cfg.users <= 0 or cfg.days <= 0 or cfg.pre_days < 0:
        raise ConfigError("users and days must be positive, pre_days >= 0")
    if not 0 <= cfg.pre_existing_fraction <= 1:
        raise ConfigError("pre_existing_fraction must be in [0, 1]")
    if cfg.start.minute or cfg.start.second or cfg.start.microsecond:
        raise ConfigError("start must be on an hour boundary")
    for name in ("drop_treatment_exposures", "duplicate_rate", "late_rate", "cross_variant_units"):
        if not 0 <= getattr(cfg.faults, name) <= 1:
            raise ConfigError(f"faults.{name} must be in [0, 1]")
    for e in cfg.experiments:
        if e.drop_treatment_exposures is not None and not 0 <= e.drop_treatment_exposures <= 1:
            raise ConfigError(f"experiments.{e.key}.drop_treatment_exposures must be in [0, 1]")
    if cfg.faults.drop_mode not in DROP_MODES:
        raise ConfigError(f"faults.drop_mode must be one of {DROP_MODES}")
    if cfg.faults.outage_hours < 0:
        raise ConfigError("faults.outage_hours must be >= 0")
    if cfg.faults.outage_hours > 0 and not cfg.faults.outage_start:
        raise ConfigError("faults.outage_hours needs faults.outage_start")
    if cfg.faults.outage_start:
        try:
            cfg.faults.outage_window_us()
        except ValueError as e:
            raise ConfigError(f"faults.outage_start: {e}") from e
    if cfg.faults.schema_drift_date:
        try:
            dt.date.fromisoformat(cfg.faults.schema_drift_date)
        except ValueError as e:
            raise ConfigError(f"faults.schema_drift_date: {e}") from e
    keys = [e.key for e in cfg.experiments]
    if len(set(keys)) != len(keys):
        raise ConfigError("experiment keys must be unique")
    by_layer: dict[str, list[tuple[int, int]]] = {}
    for e in cfg.experiments:
        controls = [v for v in e.variants if v.is_control]
        if len(controls) != 1:
            raise ConfigError(f"{e.key}: exactly one control variant required")
        if len({v.key for v in e.variants}) != len(e.variants) or len(e.variants) < 2:
            raise ConfigError(f"{e.key}: at least two variants with unique keys")
        if any(v.weight <= 0 for v in e.variants):
            raise ConfigError(f"{e.key}: weights must be positive")
        if abs(sum(v.weight for v in e.variants) - 1) > 1e-9:
            raise ConfigError(f"{e.key}: weights must sum to 1")
        for a, b in e.allocation:
            if not 0 <= a < b <= NUM_BUCKETS:
                raise ConfigError(f"{e.key}: bad allocation range [{a}, {b})")
        by_layer.setdefault(e.layer, []).extend(e.allocation)
        vkeys = {v.key for v in e.variants}
        for vkey, per_metric in e.effects.items():
            if vkey not in vkeys:
                raise ConfigError(f"{e.key}: effect for unknown variant {vkey!r}")
            if vkey == controls[0].key and any(x.value != 0 for x in per_metric.values()):
                raise ConfigError(f"{e.key}: the control variant cannot have an effect")
            for metric, eff in per_metric.items():
                if metric not in METRICS:
                    raise ConfigError(f"{e.key}: unknown metric {metric!r}; one of {METRICS}")
                if eff.kind not in ("relative", "absolute"):
                    raise ConfigError(f"{e.key}: effect kind must be relative or absolute")
                if eff.kind == "relative" and eff.value <= -1:
                    raise ConfigError(f"{e.key}: relative effect must be > -1")
    for layer, ranges in by_layer.items():
        ranges.sort()
        for (_, b1), (a2, _) in zip(ranges, ranges[1:], strict=False):
            if a2 < b1:
                raise ConfigError(f"layer {layer}: experiment allocations overlap")
