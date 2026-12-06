"""How each dataset becomes an imported experiment: arms, intended split,
metrics and the synthetic calendar (DESIGN.md §17, DECISIONS.md D60).

Splits are in the platform's 10,000 buckets, so the registry weights (split
width / 10,000, what the SRM check tests against) are the intended allocation
rounded to 1/10,000: Hillstrom 1/3 each → 0.3334/0.3333/0.3333.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

START = dt.datetime(2026, 11, 2, tzinfo=dt.UTC)  # synthetic day 0 of every dataset
SEED = 20261102


@dataclass(frozen=True)
class Arm:
    key: str
    buckets: tuple[int, int]  # [start, end) of 10,000
    is_control: bool = False

    @property
    def weight(self) -> float:
        return (self.buckets[1] - self.buckets[0]) / 10_000


@dataclass(frozen=True)
class ImportedExperiment:
    key: str  # dataset key
    experiment_id: int
    description: str
    hypothesis: str
    arms: tuple[Arm, ...]
    metrics: tuple[str, ...]
    primary_metric: str
    days: float  # stopped_at = START + days
    allocation_note: str

    @property
    def started_at(self) -> dt.datetime:
        return START

    @property
    def stopped_at(self) -> dt.datetime:
        return START + dt.timedelta(days=self.days)

    @property
    def control(self) -> str:
        return next(a.key for a in self.arms if a.is_control)

    def registry_entry(self) -> dict:
        """The analysis registry entry (analysis/spec.py)."""
        iso = "%Y-%m-%dT%H:%M:%SZ"
        return {
            "experiment_id": self.experiment_id,
            "key": self.key,
            "unit_type": "user_id",
            "started_at": self.started_at.strftime(iso),
            "stopped_at": self.stopped_at.strftime(iso),
            "variants": [
                {"key": a.key, "weight": a.weight, "is_control": a.is_control} for a in self.arms
            ],
            "primary_metric": self.primary_metric,
            "guardrails": [],
            "metrics": list(self.metrics),
        }


EXPERIMENTS: dict[str, ImportedExperiment] = {
    e.key: e
    for e in (
        ImportedExperiment(
            key="hillstrom",
            experiment_id=900,
            description="MineThatData e-mail test (Kevin Hillstrom, 2008): 64,000 recent "
            "customers got a men's merchandise e-mail, a women's merchandise e-mail, or no e-mail.",
            hypothesis="An e-mail campaign increases visits, conversions and spend in the "
            "two weeks after it is sent.",
            arms=(
                Arm("no_email", (0, 3334), is_control=True),
                Arm("mens_email", (3334, 6667)),
                Arm("womens_email", (6667, 10_000)),
            ),
            metrics=("spend", "visit", "conversion", "conversion_per_visit"),
            primary_metric="spend",
            days=14.25,
            allocation_note="1/3 each (rounded to 3334/3333/3333 buckets)",
        ),
        ImportedExperiment(
            key="cookie_cats",
            experiment_id=901,
            description="Cookie Cats (Tactile Entertainment, via DataCamp): 90,189 new players; "
            "the first gate at level 30 (control) or moved to level 40.",
            hypothesis="Moving the first gate from level 30 to level 40 changes retention.",
            arms=(Arm("gate_30", (0, 5000), is_control=True), Arm("gate_40", (5000, 10_000))),
            metrics=("active_d7", "active_d1", "gamerounds"),
            primary_metric="active_d7",
            days=21,
            allocation_note="50/50",
        ),
        ImportedExperiment(
            key="criteo_uplift",
            experiment_id=902,
            description="Criteo uplift v2.1 (Criteo AI Lab): an incrementality test of "
            "display advertising; most users were eligible for ads (treatment), a "
            "random 15% were held out (control). Intent to treat.",
            hypothesis="Being in the ad-eligible group increases site visits and conversions.",
            arms=(Arm("control", (0, 1500), is_control=True), Arm("treatment", (1500, 10_000))),
            metrics=("visit", "conversion", "conversion_per_visit"),
            primary_metric="visit",
            days=15,
            allocation_note="85% treatment (8500/1500 buckets): the v2.1 'Treatment Ratio: "
            ".85' on ailab.criteo.com (v1 stated .846)",
        ),
    )
}
