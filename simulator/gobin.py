"""Locate (and if needed build) the Go helper binaries the simulator uses."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

# binary name -> Go package (relative to the repo root, built in workspace mode)
PACKAGES = {
    "assign": "./sdk/go/cmd/assign",
    "emit": "./sink/cmd/emit",
    "pqcheck": "./sink/cmd/pqcheck",
    "livesim": "./guardrails/cmd/livesim",
    "replay": "./replay/cmd/replay",
}


def binary(name: str) -> Path:
    """Return the path of a helper binary, building it into bin/ if missing.

    ABP_BIN_DIR overrides the directory. `make bins` builds them up front.
    """
    bin_dir = Path(os.environ.get("ABP_BIN_DIR", REPO / "bin"))
    path = bin_dir / name
    if path.exists():
        return path
    go = shutil.which("go")
    if go is None:
        raise RuntimeError(f"{path} not found and no Go toolchain to build it; run `make bins`")
    bin_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run([go, "build", "-o", str(path), PACKAGES[name]], cwd=REPO, check=True)
    return path
