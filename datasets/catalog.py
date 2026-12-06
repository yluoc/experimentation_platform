"""The three datasets: where they come from and what their raw file looks like."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
RAW_ROOT = Path(os.environ.get("ABP_RAW_DIR", REPO / "data" / "raw"))
FIXTURES = REPO / "datasets" / "fixtures"


@dataclass(frozen=True)
class Dataset:
    key: str
    slug: str  # Kaggle owner/dataset
    file: str  # the CSV inside the download
    columns: tuple[str, ...]  # expected header, in order
    experiment_id: int  # id used when registering the imported experiment
    fixture: str  # "sample" (license allows a real sample) or "synthetic"

    @property
    def url(self) -> str:
        return f"https://www.kaggle.com/datasets/{self.slug}"

    def raw_dir(self, root: Path | None = None) -> Path:
        return (root or RAW_ROOT) / self.key

    def raw_path(self, root: Path | None = None) -> Path:
        return self.raw_dir(root) / self.file


DATASETS: dict[str, Dataset] = {
    d.key: d
    for d in (
        Dataset(
            key="hillstrom",
            slug="bofulee/kevin-hillstrom-minethatdata-e-mailanalytics",
            file="Kevin_Hillstrom_MineThatData_E-MailAnalytics_DataMiningChallenge_2008.03.20.csv",
            columns=(
                "recency",
                "history_segment",
                "history",
                "mens",
                "womens",
                "zip_code",
                "newbie",
                "channel",
                "segment",
                "visit",
                "conversion",
                "spend",
            ),
            experiment_id=900,
            fixture="sample",
        ),
        Dataset(
            key="cookie_cats",
            slug="mursideyarkin/mobile-games-ab-testing-cookie-cats",
            file="cookie_cats.csv",
            columns=("userid", "version", "sum_gamerounds", "retention_1", "retention_7"),
            experiment_id=901,
            fixture="synthetic",
        ),
        Dataset(
            key="criteo_uplift",
            slug="arashnic/uplift-modeling",
            file="criteo-uplift-v2.1.csv",
            columns=(
                *(f"f{i}" for i in range(12)),
                "treatment",
                "conversion",
                "visit",
                "exposure",
            ),
            experiment_id=902,
            fixture="synthetic",
        ),
    )
}
