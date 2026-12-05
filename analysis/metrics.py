"""Metric catalogue: how raw metric events become analysis metrics.

Raw events (``metrics.v1``) carry a ``metric_name`` and a ``value``. Each
analysis metric is either

- ``mean``: the per-unit sum of one raw metric over the analysis window,
  averaged over units (e.g. sessions per user), or
- ``ratio``: ``Σ numerator / Σ denominator`` over units, both per-unit sums
  (e.g. CTR = clicks / impressions), analysed with the delta method.

A metric's ``harmful`` direction and ``tolerance`` are used when an
experiment lists it as a guardrail.
"""

from __future__ import annotations

from dataclasses import dataclass

# Raw metric names, in the order the Spark job pivots them.
RAW_METRICS: tuple[str, ...] = ("sessions", "impressions", "clicks", "revenue", "latency_ms")


@dataclass(frozen=True)
class Metric:
    name: str
    kind: str  # "mean" | "ratio"
    numerator: str  # raw metric (the outcome itself for mean metrics)
    denominator: str | None = None
    harmful: str | None = None  # "increase" | "decrease"
    tolerance: float = 0.02  # guardrail non-inferiority margin (relative)


METRICS: dict[str, Metric] = {
    m.name: m
    for m in (
        Metric("sessions", "mean", "sessions", harmful="decrease"),
        Metric("impressions", "mean", "impressions", harmful="decrease"),
        Metric("clicks", "mean", "clicks", harmful="decrease"),
        Metric("revenue", "mean", "revenue", harmful="decrease"),
        Metric("latency_ms", "mean", "latency_ms", harmful="increase"),
        Metric("ctr", "ratio", "clicks", "impressions", harmful="decrease"),
        Metric("latency_per_session", "ratio", "latency_ms", "sessions", harmful="increase"),
    )
}

RATIO_PAIRS: tuple[tuple[str, str], ...] = tuple(
    sorted({(m.numerator, m.denominator) for m in METRICS.values() if m.denominator is not None})
)

for _m in METRICS.values():
    assert _m.numerator in RAW_METRICS and (_m.denominator in (None, *RAW_METRICS))
    assert (_m.kind == "ratio") == (_m.denominator is not None), _m.name
