"""Metric catalogue: how raw metric events become analysis metrics.

Raw events (``metrics.v1``) carry a ``metric_name`` and a ``value``. Each
analysis metric is either

- ``mean``: the per-unit sum of one raw metric over the analysis window,
  averaged over units (e.g. sessions per user), or
- ``ratio``: ``Σ numerator / Σ denominator`` over units, both per-unit sums
  (e.g. CTR = clicks / impressions), analysed with the delta method.

A metric's ``direction`` says which way is good (``higher_is_better``,
``lower_is_better`` or ``neutral``; phase 15). The dashboard colours a lift by it,
and a guardrail's harmful side is derived from it (:func:`harmful`), so there is
one field. ``tolerance`` is the guardrail non-inferiority margin. The same
catalogue is upserted into the Postgres ``metric_catalog`` table on every load
(migration 0007, ``analysis/store.py``). ``display`` is the dashboard label and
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
    # Pricing integration kit (phase 17, docs/INTEGRATION_PRICING.md).
    "fare_quote",
    "booking",
    "trip_completed",
    "fare_amount",
    "cancellation",
)


@dataclass(frozen=True)
class Metric:
    name: str
    kind: str  # "mean" | "ratio"
    numerator: str  # raw metric (the outcome itself for mean metrics)
    denominator: str | None = None
    direction: str = "higher_is_better"  # higher_is_better | lower_is_better | neutral
    tolerance: float = 0.02  # guardrail non-inferiority margin (relative)
    display: str = ""
    type: str = "count"  # count | proportion | heavy_tailed | ratio


METRICS: dict[str, Metric] = {
    m.name: m
    for m in (
        Metric("sessions", "mean", "sessions", display="Sessions per user"),
        Metric("impressions", "mean", "impressions", display="Impressions per user"),
        Metric("clicks", "mean", "clicks", display="Clicks per user"),
        Metric(
            "revenue",
            "mean",
            "revenue",
            display="Revenue per user",
            type="heavy_tailed",
        ),
        Metric(
            "latency_ms", "mean", "latency_ms", direction="lower_is_better", display="Latency (ms)"
        ),
        Metric(
            "ctr",
            "ratio",
            "clicks",
            "impressions",
            display="Click-through rate",
            type="ratio",
        ),
        Metric(
            "latency_per_session",
            "ratio",
            "latency_ms",
            "sessions",
            direction="lower_is_better",
            display="Latency per session",
            type="ratio",
        ),
        # Real datasets (phase 11): Hillstrom, Cookie Cats, Criteo uplift.
        Metric("visit", "mean", "visit", display="Visited", type="proportion"),
        Metric(
            "conversion",
            "mean",
            "conversion",
            display="Converted",
            type="proportion",
        ),
        Metric(
            "spend",
            "mean",
            "spend",
            display="Spend per customer ($)",
            type="heavy_tailed",
        ),
        Metric(
            "conversion_per_visit",
            "ratio",
            "conversion",
            "visit",
            display="Conversions per visit",
            type="ratio",
        ),
        Metric(
            "active_d1",
            "mean",
            "active_d1",
            display="Day-1 retention",
            type="proportion",
        ),
        Metric(
            "active_d7",
            "mean",
            "active_d7",
            display="Day-7 retention",
            type="proportion",
        ),
        Metric(
            "gamerounds",
            "mean",
            "gamerounds",
            display="Game rounds (14 days)",
            type="heavy_tailed",
        ),
        # Pricing (phase 17): a fare service A/B testing surge rules, unit = rider.
        Metric(
            "booking_conversion",
            "ratio",
            "booking",
            "fare_quote",
            display="Booking conversion (bookings / quotes)",
            type="ratio",
        ),
        Metric(
            "fare_per_trip",
            "ratio",
            "fare_amount",
            "trip_completed",
            direction="neutral",
            display="Fare per completed trip ($)",
            type="ratio",
        ),
        Metric(
            "revenue_per_rider",
            "mean",
            "fare_amount",
            display="Revenue per rider ($)",
            type="heavy_tailed",
        ),
        Metric(
            "cancellation_rate",
            "ratio",
            "cancellation",
            "booking",
            direction="lower_is_better",
            display="Cancellation rate (cancellations / bookings)",
            type="ratio",
        ),
    )
}

# The pricing experiment's metrics (docs/INTEGRATION_PRICING.md): primary
# revenue_per_rider, guardrail cancellation_rate.
PRICING_METRICS: tuple[str, ...] = (
    "revenue_per_rider",
    "booking_conversion",
    "fare_per_trip",
    "cancellation_rate",
)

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

DIRECTIONS: tuple[str, ...] = ("higher_is_better", "lower_is_better", "neutral")

RATIO_PAIRS: tuple[tuple[str, str], ...] = tuple(
    sorted({(m.numerator, m.denominator) for m in METRICS.values() if m.denominator is not None})
)

for _m in METRICS.values():
    assert _m.numerator in RAW_METRICS and (_m.denominator in (None, *RAW_METRICS))
    assert (_m.kind == "ratio") == (_m.denominator is not None), _m.name
    assert _m.display and _m.type in ("count", "proportion", "heavy_tailed", "ratio"), _m.name
    assert (_m.type == "ratio") == (_m.kind == "ratio"), _m.name
    assert _m.direction in DIRECTIONS, _m.name


def harmful(m: Metric) -> str | None:
    """The guardrail's harmful change: ``decrease`` for higher-is-better metrics,
    ``increase`` for lower-is-better ones, None for neutral metrics (which cannot
    be guardrails; analysis/spec.py rejects them)."""
    return {"higher_is_better": "decrease", "lower_is_better": "increase"}.get(m.direction)


def catalog() -> dict[str, dict[str, str]]:
    """Display name, type, kind and direction of every metric (dashboard/src/metrics.json)."""
    return {
        m.name: {"display": m.display, "type": m.type, "kind": m.kind, "direction": m.direction}
        for m in METRICS.values()
    }


# Columns of the Postgres metric_catalog table (migration 0007), in order.
CATALOG_COLUMNS: tuple[str, ...] = (
    "metric",
    "kind",
    "numerator",
    "denominator",
    "direction",
    "tolerance",
    "display",
    "type",
)


def catalog_rows() -> list[dict]:
    """One metric_catalog row per metric (loaded by analysis/store.py)."""
    return [
        {
            "metric": m.name,
            "kind": m.kind,
            "numerator": m.numerator,
            "denominator": m.denominator,
            "direction": m.direction,
            "tolerance": m.tolerance,
            "display": m.display,
            "type": m.type,
        }
        for m in METRICS.values()
    ]


if __name__ == "__main__":  # python -m analysis.metrics > dashboard/src/metrics.json
    import json

    print(json.dumps(catalog(), indent=2, sort_keys=True))
