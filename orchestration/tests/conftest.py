"""Fixtures for the orchestration tests: small simulated runs, one per fault,
and a webhook stub. pg_url (a migrated Postgres database) is in the root
conftest.py."""

from __future__ import annotations

import threading
from pathlib import Path

import pytest

from orchestration.testing import FAULTS, simulate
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
