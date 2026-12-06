"""The experiment registry the pipeline analyses: from a file or from Postgres.

``ABP_REGISTRY`` is either a path to an ``experiments.json`` (what the
simulator writes) or ``postgres``, in which case the registry is built from
the config store: every experiment that has started (status ``running`` or
``stopped``), its variants with weight = split width / 10000, start and stop
times, primary metric and guardrails (migration 0003) and the metric list
(migration 0005; NULL = the default set). The document has the
same shape either way and is validated by :mod:`analysis.spec`.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path

from analysis import spec as spec_mod

POSTGRES = "postgres"

_TS = """to_char({col} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')"""

REGISTRY_SQL = f"""
SELECT json_build_object('experiments', coalesce(json_agg(e ORDER BY e.experiment_id), '[]'))
FROM (
    SELECT x.id AS experiment_id,
           x.key,
           x.unit_type,
           {_TS.format(col="x.started_at")} AS started_at,
           {_TS.format(col="x.stopped_at")} AS stopped_at,
           x.primary_metric,
           x.guardrails,
           x.metrics,
           (SELECT json_agg(json_build_object(
                       'key', v.key,
                       'weight', (upper(v.split) - lower(v.split)) / 10000.0,
                       'is_control', v.is_control) ORDER BY v.key)
              FROM variants v WHERE v.experiment_id = x.id) AS variants
    FROM experiments x
    WHERE x.status <> 'draft'
) e
"""


def document(source: str, database_url: str = "") -> dict:
    """The registry as a JSON document."""
    if source == POSTGRES:
        if not database_url:
            raise ValueError("ABP_REGISTRY=postgres needs a database URL")
        p = subprocess.run(
            ["psql", database_url, "-X", "-q", "-tA", "-v", "ON_ERROR_STOP=1", "-c", REGISTRY_SQL],
            capture_output=True,
            text=True,
            check=False,
        )
        if p.returncode != 0:
            raise RuntimeError(f"reading the registry from Postgres failed: {p.stderr.strip()}")
        return json.loads(p.stdout)
    return json.loads(Path(source).read_text())


def load(source: str, database_url: str = "") -> list[spec_mod.ExperimentSpec]:
    doc = document(source, database_url)
    specs = [spec_mod.from_dict(d) for d in doc["experiments"]]
    if len({s.experiment_id for s in specs}) != len(specs):
        raise spec_mod.SpecError("duplicate experiment_id in registry")
    return specs


def write(specs_doc: dict, path: Path) -> None:
    Path(path).write_text(json.dumps(specs_doc, indent=2, sort_keys=True) + "\n")


def digest(specs: list[spec_mod.ExperimentSpec]) -> str:
    """A stable hash of what the analysis uses from the registry."""
    return hashlib.sha256(repr(sorted(specs, key=lambda s: s.experiment_id)).encode()).hexdigest()
