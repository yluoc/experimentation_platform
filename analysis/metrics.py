"""Metric catalogue: how raw metric events become analysis metrics.

Raw events (``metrics.v1``) carry a ``metric_name`` and a ``value``. Each
analysis metric is either

- ``mean``: the per-unit sum of one raw metric over the analysis window,
  averaged over units (e.g. sessions per user), or
- ``ratio``: ``Σ numerator / Σ denominator`` over units, both per-unit sums
  (e.g. CTR = clicks / impressions), analysed with the delta method.

A metric's ``harmful`` direction and ``tolerance`` are used when an
experiment lists it as a guardrail. ``display`` is the dashboard label and
``type`` says what the per-unit value is (``count``, ``proportion`` (0/1 per
unit), ``heavy_tailed`` mean, or ``ratio``).

An experiment analyses the metrics its registry entry lists (``metrics``),
or :data:`DEFAULT_METRICS`: the simulator's set. The real-dataset metrics
(phase 11, ``datasets/``) are only computed for the experiments that list them.
"""

from __future__ import annotations

from dataclasses import dataclass

# Raw metric names, in a fixed order (the order of the metric_catalog rows).
RAW_METRICS: tuple[str, ...] = (
    "sessions",
    "impressions",
    "clicks",
    "revenue",
    "latency_ms",
    # Real datasets (phase 11).
    "visit",
    "conversion",
    "spend",
    "active_d1",
    "active_d7",
    "gamerounds",
)


@dataclass(frozen=True)
class Metric:
    name: str
    kind: str  # "mean" | "ratio"
    numerator: str  # raw metric (the outcome itself for mean metrics)
    denominator: str | None = None
    harmful: str | None = None  # "increase" | "decrease"
    tolerance: float = 0.02  # guardrail non-inferiority margin (relative)
    display: str = ""
    type: str = "count"  # count | proportion | heavy_tailed | ratio


METRICS: dict[str, Metric] = {
    m.name: m
    for m in (
        Metric("sessions", "mean", "sessions", harmful="decrease", display="Sessions per user"),
        Metric(
            "impressions", "mean", "impressions", harmful="decrease", display="Impressions per user"
        ),
        Metric("clicks", "mean", "clicks", harmful="decrease", display="Clicks per user"),
        Metric(
            "revenue",
            "mean",
            "revenue",
            harmful="decrease",
            display="Revenue per user",
            type="heavy_tailed",
        ),
        Metric("latency_ms", "mean", "latency_ms", harmful="increase", display="Latency (ms)"),
        Metric(
            "ctr",
            "ratio",
            "clicks",
            "impressions",
            harmful="decrease",
            display="Click-through rate",
            type="ratio",
        ),
        Metric(
            "latency_per_session",
            "ratio",
            "latency_ms",
            "sessions",
            harmful="increase",
            display="Latency per session",
            type="ratio",
        ),
        # Real datasets (phase 11): Hillstrom, Cookie Cats, Criteo uplift.
        Metric("visit", "mean", "visit", harmful="decrease", display="Visited", type="proportion"),
        Metric(
            "conversion",
            "mean",
            "conversion",
            harmful="decrease",
            display="Converted",
            type="proportion",
        ),
        Metric(
            "spend",
            "mean",
            "spend",
            harmful="decrease",
            display="Spend per customer ($)",
            type="heavy_tailed",
        ),
        Metric(
            "conversion_per_visit",
            "ratio",
            "conversion",
            "visit",
            harmful="decrease",
            display="Conversions per visit",
            type="ratio",
        ),
        Metric(
            "active_d1",
            "mean",
            "active_d1",
            harmful="decrease",
            display="Day-1 retention",
            type="proportion",
        ),
        Metric(
            "active_d7",
            "mean",
            "active_d7",
            harmful="decrease",
            display="Day-7 retention",
            type="proportion",
        ),
        Metric(
            "gamerounds",
            "mean",
            "gamerounds",
            harmful="decrease",
            display="Game rounds (14 days)",
            type="heavy_tailed",
        ),
    )
}

# What an experiment analyses when its registry entry has no ``metrics``.
DEFAULT_METRICS: tuple[str, ...] = (
    "sessions",
    "impressions",
    "clicks",
    "revenue",
    "latency_ms",
    "ctr",
    "latency_per_session",
)

RATIO_PAIRS: tuple[tuple[str, str], ...] = tuple(
    sorted({(m.numerator, m.denominator) for m in METRICS.values() if m.denominator is not None})
)

for _m in METRICS.values():
    assert _m.numerator in RAW_METRICS and (_m.denominator in (None, *RAW_METRICS))
    assert (_m.kind == "ratio") == (_m.denominator is not None), _m.name
    assert _m.display and _m.type in ("count", "proportion", "heavy_tailed", "ratio"), _m.name
    assert (_m.type == "ratio") == (_m.kind == "ratio"), _m.name


def catalog() -> dict[str, dict[str, str]]:
    """Display name, type and kind of every metric (dashboard/src/metrics.json)."""
    return {
        m.name: {"display": m.display, "type": m.type, "kind": m.kind} for m in METRICS.values()
    }


if __name__ == "__main__":  # python -m analysis.metrics > dashboard/src/metrics.json
    import json

    print(json.dumps(catalog(), indent=2, sort_keys=True))
