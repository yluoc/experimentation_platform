"""``make datasets``: download each dataset into ``data/raw/<key>/`` and check it.

Credentials (never committed, never printed): ``KAGGLE_API_TOKEN``, or
``KAGGLE_USERNAME`` + ``KAGGLE_KEY``, or ``~/.kaggle/kaggle.json`` /
``~/.kaggle/access_token``. The Makefile loads ``.env`` into the environment.

The first successful download records the file's SHA-256, size and row count
in ``datasets/manifest.yaml``; later runs (and files placed by hand) must
match it. Without credentials, or when a download fails, it prints how to
download the file by hand and continues with the datasets that are present.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path

import yaml

from datasets.catalog import DATASETS, REPO, Dataset

MANIFEST = REPO / "datasets" / "manifest.yaml"


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while b := f.read(1 << 22):
            h.update(b)
    return h.hexdigest()


def count_rows(path: Path) -> int:
    """Data rows (lines after the header)."""
    n = 0
    with open(path, "rb") as f:
        while b := f.read(1 << 22):
            n += b.count(b"\n")
    return n - 1


def load_manifest(path: Path = MANIFEST) -> dict:
    if not path.exists():
        return {}
    return yaml.safe_load(path.read_text()) or {}


def save_manifest(m: dict, path: Path = MANIFEST) -> None:
    head = (
        "# Written by `make datasets` after the first download; checked on every later run.\n"
        "# sha256/bytes/rows are of the CSV in data/raw/<key>/ (data/ is not committed).\n"
    )
    path.write_text(head + yaml.safe_dump(m, sort_keys=True))


def have_credentials(env: dict | None = None, home: Path | None = None) -> bool:
    env = os.environ if env is None else env
    home = Path.home() if home is None else home
    if env.get("KAGGLE_API_TOKEN") or (env.get("KAGGLE_USERNAME") and env.get("KAGGLE_KEY")):
        return True
    return (home / ".kaggle" / "kaggle.json").exists() or (
        home / ".kaggle" / "access_token"
    ).exists()


def manual_instructions(d: Dataset, raw: Path) -> str:
    return (
        f"  {d.key}: download it by hand:\n"
        f"    1. open {d.url} and click Download (a free Kaggle account is needed)\n"
        f"    2. unzip it and put {d.file} into {d.raw_dir(raw)}/\n"
        f"    3. run `make datasets` again to verify the checksum\n"
        f"  or set KAGGLE_API_TOKEN (Kaggle > Settings > API > Create New Token) in .env"
    )


@dataclass
class Status:
    key: str
    state: str  # ok | downloaded | missing | failed | mismatch
    detail: str = ""


def kaggle_download(d: Dataset, raw: Path) -> None:
    """Download with kagglehub straight into data/raw/<key>/."""
    import kagglehub  # optional group "datasets"

    out = d.raw_dir(raw)
    out.mkdir(parents=True, exist_ok=True)
    got = Path(kagglehub.dataset_download(d.slug, output_dir=str(out)))
    if not (out / d.file).exists():  # some versions return a nested directory
        found = next(got.rglob(d.file), None)
        if found is None:
            raise FileNotFoundError(f"{d.file} not in the download of {d.slug}")
        shutil.move(str(found), out / d.file)


def ensure(
    d: Dataset,
    raw: Path,
    manifest: dict,
    downloader=kaggle_download,
    creds: bool | None = None,
) -> Status:
    path = d.raw_path(raw)
    fresh = False
    if not path.exists():
        if not (have_credentials() if creds is None else creds):
            return Status(d.key, "missing", "no Kaggle credentials")
        try:
            downloader(d, raw)
        except Exception as e:  # network, auth, Kaggle errors
            return Status(d.key, "failed", f"{type(e).__name__}: {e}")
        fresh = True
    with open(path, encoding="utf-8") as f:
        header = tuple(f.readline().strip().replace('"', "").split(","))
    if header != d.columns:
        return Status(d.key, "mismatch", f"unexpected columns {header}")
    digest = sha256(path)
    entry = manifest.get(d.key)
    if entry is None:
        manifest[d.key] = {
            "slug": d.slug,
            "file": d.file,
            "sha256": digest,
            "bytes": path.stat().st_size,
            "rows": count_rows(path),
        }
        return Status(d.key, "downloaded" if fresh else "ok", "checksum recorded")
    if entry["sha256"] != digest:
        return Status(d.key, "mismatch", f"sha256 {digest} != manifest {entry['sha256']}")
    return Status(d.key, "downloaded" if fresh else "ok", "checksum verified")


def main(keys: list[str] | None = None, raw: Path | None = None) -> int:
    from datasets.catalog import RAW_ROOT

    raw = raw or RAW_ROOT
    manifest = load_manifest()
    statuses = [ensure(DATASETS[k], raw, manifest) for k in (keys or list(DATASETS))]
    save_manifest(manifest)
    for s in statuses:
        print(f"{s.key:14s} {s.state:10s} {s.detail}")
    missing = [s for s in statuses if s.state in ("missing", "failed")]
    if missing:
        print("\nSome datasets are not available; continuing with the others.")
        for s in missing:
            print(manual_instructions(DATASETS[s.key], raw))
    if any(s.state == "mismatch" for s in statuses):
        print("\nA file does not match datasets/manifest.yaml: delete it and download again.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:] or None))
