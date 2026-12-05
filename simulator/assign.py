"""Assignment through the real Go SDK evaluator (DECISIONS.md D21).

The simulator builds a ConfigSnapshot (protojson) from its config and pipes
unit IDs through `sdk/go/cmd/assign`, which runs `eval.Compile` and
`Snapshot.Evaluate`. Simulated assignments are therefore exactly what a
production SDK computes for the same snapshot.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from simulator import gobin
from simulator.config import NUM_BUCKETS, SimConfig

UNIT_TYPE = "user_id"


@dataclass(frozen=True)
class ExperimentIds:
    key: str
    experiment_id: int
    layer_id: int
    variant_keys: tuple[str, ...]  # index = variant code used in arrays
    control: int  # code of the control variant


def split_ranges(weights: list[float]) -> list[tuple[int, int]]:
    """Cumulative weights -> contiguous [start, end) ranges over 10,000 buckets."""
    bounds = [0]
    acc = 0.0
    for w in weights:
        acc += w
        bounds.append(round(acc * NUM_BUCKETS))
    bounds[-1] = NUM_BUCKETS
    ranges = list(zip(bounds, bounds[1:], strict=False))
    if any(b <= a for a, b in ranges):
        raise ValueError(f"weights {weights} give an empty variant split")
    return ranges


def build_snapshot(cfg: SimConfig) -> tuple[dict, list[ExperimentIds]]:
    """Return (protojson ConfigSnapshot, ids per experiment in config order)."""
    layers: dict[str, dict] = {}
    ids: list[ExperimentIds] = []
    for i, e in enumerate(cfg.experiments):
        layer = layers.get(e.layer)
        if layer is None:
            layer = {
                "id": str(len(layers) + 1),
                "key": e.layer,
                "salt": f"sim-{cfg.seed}-layer-{e.layer}",
                "experiments": [],
            }
            layers[e.layer] = layer
        exp_id = 100 + i
        variants = []
        for j, (v, (a, b)) in enumerate(
            zip(e.variants, split_ranges([v.weight for v in e.variants]), strict=True)
        ):
            variants.append(
                {
                    "id": str(exp_id * 100 + j),
                    "key": v.key,
                    "isControl": v.is_control,
                    "split": {"start": a, "end": b},
                }
            )
        layer["experiments"].append(
            {
                "id": str(exp_id),
                "key": e.key,
                "salt": f"sim-{cfg.seed}-exp-{e.key}",
                "unitType": UNIT_TYPE,
                "allocation": [{"start": a, "end": b} for a, b in e.allocation],
                "variants": variants,
            }
        )
        ids.append(
            ExperimentIds(
                key=e.key,
                experiment_id=exp_id,
                layer_id=int(layer["id"]),
                variant_keys=tuple(v.key for v in e.variants),
                control=next(j for j, v in enumerate(e.variants) if v.is_control),
            )
        )
    snapshot = {"version": str(cfg.config_version), "layers": list(layers.values())}
    return snapshot, ids


def assign(snapshot: dict, ids: list[ExperimentIds], unit_ids: list[str], workdir: Path):
    """Evaluate every unit with the Go SDK.

    Returns an int8 array of shape (len(ids), len(unit_ids)): the variant code
    per (experiment, unit), or -1 when the unit is not in the experiment.
    """
    snap_path = workdir / "snapshot.json"
    snap_path.write_text(json.dumps(snapshot, indent=1, sort_keys=True) + "\n")
    lines = "".join(json.dumps({"ids": {UNIT_TYPE: u}}) + "\n" for u in unit_ids)
    out = subprocess.run(
        [str(gobin.binary("assign")), "-snapshot", str(snap_path)],
        input=lines.encode(),
        capture_output=True,
        check=True,
    ).stdout.decode()
    by_exp = {
        x.experiment_id: (k, {v: j for j, v in enumerate(x.variant_keys)})
        for k, x in enumerate(ids)
    }
    codes = np.full((len(ids), len(unit_ids)), -1, dtype=np.int8)
    rows = out.splitlines()
    if len(rows) != len(unit_ids):
        raise RuntimeError(f"assign returned {len(rows)} lines for {len(unit_ids)} units")
    for u, row in enumerate(rows):
        for a in json.loads(row)["assignments"]:
            k, vmap = by_exp[a["experiment_id"]]
            codes[k, u] = vmap[a["variant"]]
    return codes
