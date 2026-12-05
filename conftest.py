"""Shared pytest fixtures: a Spark session and a migrated Postgres database."""

import os
import subprocess
import uuid
from pathlib import Path

import pytest


@pytest.fixture(scope="session")
def spark():
    from analysis.jobs.spark import session

    s = session(shuffle_partitions=2, driver_memory="2g")
    yield s
    s.stop()


@pytest.fixture
def pg_url():
    """A fresh database with every migration applied; skipped without Postgres."""
    base = os.environ.get("ABP_TEST_DATABASE_URL")
    if not base:
        pytest.skip("needs Postgres (make up; ABP_TEST_DATABASE_URL)")
    name = f"abp_py_test_{uuid.uuid4().hex[:8]}"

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
        migrations = sorted((Path(__file__).parent / "assignment" / "migrations").glob("*.sql"))
        assert len(migrations) >= 3
        for f in migrations:
            psql(url, "-f", str(f))
        yield url
    finally:
        psql(base, "-c", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
