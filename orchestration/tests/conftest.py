"""Fixtures for the orchestration tests: small simulated runs, one per fault,
a webhook stub and a migrated Postgres database."""

from __future__ import annotations

import os
import subprocess
import threading
import uuid
from pathlib import Path

import pytest

from orchestration.testing import FAULTS, REPO, simulate
from orchestration.webhook import make_server


@pytest.fixture(scope="session")
def datasets(tmp_path_factory):
    """name -> run directory (data/, experiments.json, ground_truth.json), built on demand."""
    root = tmp_path_factory.mktemp("datasets")
    cache: dict[str, Path] = {}

    def get(name: str) -> Path:
        if name not in cache:
            cache[name] = simulate(root / name, FAULTS[name])
        return cache[name]

    return get


@pytest.fixture
def webhook(tmp_path):
    """A running webhook stub; yields (url, alerts file)."""
    out = tmp_path / "alerts.jsonl"
    srv = make_server(out, port=0)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield f"http://127.0.0.1:{srv.server_address[1]}/", out
    srv.shutdown()


@pytest.fixture
def pg_url():
    """A fresh database with every migration applied; skipped without Postgres."""
    base = os.environ.get("ABP_TEST_DATABASE_URL")
    if not base:
        pytest.skip("needs Postgres (make up; ABP_TEST_DATABASE_URL)")
    name = f"abp_orch_test_{uuid.uuid4().hex[:8]}"

    def psql(url, *args):
        return subprocess.run(
            ["psql", url, "-X", "-q", "-tA", "-v", "ON_ERROR_STOP=1", *args],
            capture_output=True,
            text=True,
            check=True,
        ).stdout

    psql(base, "-c", f"CREATE DATABASE {name}")
    url = base.rsplit("/", 1)[0] + "/" + name
    try:
        migrations = sorted((REPO / "assignment" / "migrations").glob("*.sql"))
        assert len(migrations) >= 3, REPO
        for f in migrations:
            psql(url, "-f", str(f))
        yield url
    finally:
        psql(base, "-c", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
