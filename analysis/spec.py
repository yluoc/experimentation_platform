"""Experiment registry: what the analysis needs to know about each experiment.

The analysis reads a JSON registry (``experiments.json``)::

    {"experiments": [{
        "experiment_id": 100, "key": "checkout_button", "unit_type": "user_id",
        "started_at": "2026-11-16T00:00:00Z", "stopped_at": "2026-11-30T00:00:00Z",
        "primary_metric": "revenue", "guardrails": ["latency_per_session"],
        "pre_days": 14,
        "variants": [{"key": "control", "weight": 0.5, "is_control": true},
                     {"key": "treatment", "weight": 0.5, "is_control": false}]}]}

The simulator writes it next to its output; phase 5 will build the same
document from Postgres (``experiments`` + ``variants``, weights = split width
/ 10000). ``stopped_at``, ``primary_metric``, ``guardrails`` and ``pre_days``
are optional, and so is ``metrics``, the analysis metrics to compute
(default ``analysis.metrics.DEFAULT_METRICS``; imported real datasets list
their own, phase 11).
"""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from pathlib import Path

from analysis.metrics import DEFAULT_METRICS, METRICS

DEFAULT_PRIMARY = "sessions"
DEFAULT_GUARDRAILS = ("latency_per_session",)
DEFAULT_PRE_DAYS = 14  # D9


class SpecError(ValueError):
    pass


@dataclass(frozen=True)
class VariantSpec:
    key: str
    weight: float
    is_control: bool


@dataclass(frozen=True)
class ExperimentSpec:
    experiment_id: int
    key: str
    unit_type: str
    started_at: dt.datetime
    stopped_at: dt.datetime | None
    variants: tuple[VariantSpec, ...]
    primary_metric: str = DEFAULT_PRIMARY
    guardrails: tuple[str, ...] = DEFAULT_GUARDRAILS
    pre_days: int = DEFAULT_PRE_DAYS
    metrics: tuple[str, ...] = DEFAULT_METRICS

    @property
    def control(self) -> str:
        return next(v.key for v in self.variants if v.is_control)

    @property
    def pre_start(self) -> dt.datetime:
        return self.started_at - dt.timedelta(days=self.pre_days)

    def role(self, metric: str) -> str:
        if metric == self.primary_metric:
            return "primary"
        if metric in self.guardrails:
            return "guardrail"
        return "secondary"

    def end(self, as_of: dt.date) -> dt.datetime:
        """Exclusive end of the analysis window for the snapshot ``as_of``."""
        day_end = dt.datetime.combine(as_of + dt.timedelta(days=1), dt.time(), dt.UTC)
        return min(day_end, self.stopped_at) if self.stopped_at else day_end

    def as_of_dates(self, run_date: dt.date) -> list[dt.date]:
        """Snapshot dates from the start day up to ``run_date`` (or the last day before stop)."""
        last = run_date
        if self.stopped_at is not None:
            last = min(last, (self.stopped_at - dt.timedelta(microseconds=1)).date())
        first = self.started_at.date()
        return [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]


def parse_time(s: str) -> dt.datetime:
    t = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise SpecError(f"timestamp {s!r} needs a UTC offset")
    return t.astimezone(dt.UTC)


def from_dict(d: dict) -> ExperimentSpec:
    try:
        variants = tuple(
            VariantSpec(str(v["key"]), float(v["weight"]), bool(v.get("is_control", False)))
            for v in d["variants"]
        )
        spec = ExperimentSpec(
            experiment_id=int(d["experiment_id"]),
            key=str(d["key"]),
            unit_type=str(d.get("unit_type", "user_id")),
            started_at=parse_time(d["started_at"]),
            stopped_at=parse_time(d["stopped_at"]) if d.get("stopped_at") else None,
            variants=variants,
            primary_metric=d.get("primary_metric") or DEFAULT_PRIMARY,
            guardrails=tuple(d.get("guardrails", DEFAULT_GUARDRAILS)),
            pre_days=int(d.get("pre_days", DEFAULT_PRE_DAYS)),
            metrics=tuple(d.get("metrics") or DEFAULT_METRICS),
        )
    except (KeyError, TypeError, ValueError) as e:
        raise SpecError(f"bad experiment entry {d.get('key', '?')!r}: {e}") from e
    validate(spec)
    return spec


def validate(s: ExperimentSpec) -> None:
    if sum(v.is_control for v in s.variants) != 1:
        raise SpecError(f"{s.key}: exactly one control variant required")
    if len({v.key for v in s.variants}) != len(s.variants) or len(s.variants) < 2:
        raise SpecError(f"{s.key}: at least two variants with unique keys")
    if any(v.weight <= 0 for v in s.variants):
        raise SpecError(f"{s.key}: variant weights must be positive")
    for m in (*s.metrics, s.primary_metric, *s.guardrails):
        if m not in METRICS:
            raise SpecError(f"{s.key}: unknown metric {m!r}; one of {sorted(METRICS)}")
    if len(set(s.metrics)) != len(s.metrics):
        raise SpecError(f"{s.key}: duplicate metrics")
    for m in (s.primary_metric, *s.guardrails):
        if m not in s.metrics:
            raise SpecError(f"{s.key}: {m!r} is not among the experiment's metrics")
    for m in s.guardrails:
        if METRICS[m].direction == "neutral":
            raise SpecError(
                f"{s.key}: {m!r} has no good direction (neutral), so it cannot be a guardrail"
            )
    if s.primary_metric in s.guardrails:
        raise SpecError(f"{s.key}: the primary metric cannot also be a guardrail")
    if s.stopped_at is not None and s.stopped_at <= s.started_at:
        raise SpecError(f"{s.key}: stopped_at must be after started_at")
    if s.pre_days < 1:
        raise SpecError(f"{s.key}: pre_days must be >= 1")


def load(path: str | Path) -> list[ExperimentSpec]:
    doc = json.loads(Path(path).read_text())
    specs = [from_dict(d) for d in doc["experiments"]]
    if len({s.experiment_id for s in specs}) != len(specs):
        raise SpecError("duplicate experiment_id in registry")
    return specs
