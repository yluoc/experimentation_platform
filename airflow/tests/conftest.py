"""Fixtures for the DAG tests, which run inside the Airflow image (make test-airflow).

Airflow reads its configuration when it is first imported, so the
environment is set here, before any test imports it: a throwaway
AIRFLOW_HOME with a SQLite metadata database (never the service's
``airflow`` database), the image's dags folder, no examples.
"""

from __future__ import annotations

import os
import subprocess
import tempfile
import uuid
from pathlib import Path

import pytest

DAGS = Path(os.environ.get("ABP_DAGS_FOLDER", "/opt/airflow/dags"))
MIGRATIONS = Path(os.environ.get("ABP_HOME", "/opt/abplatform")) / "assignment" / "migrations"
_HOME = Path(tempfile.mkdtemp(prefix="abp-airflow-test-"))
os.environ.update(
    AIRFLOW_HOME=str(_HOME),
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{_HOME}/airflow.db",
    AIRFLOW__CORE__DAGS_FOLDER=str(DAGS),
    AIRFLOW__CORE__LOAD_EXAMPLES="False",
    AIRFLOW__CORE__EXECUTOR="LocalExecutor",
)


@pytest.fixture(scope="session")
def airflow_db():
    """A migrated SQLite metadata database for dag.test()."""
    subprocess.run(["airflow", "db", "migrate"], check=True, capture_output=True)
    return _HOME / "airflow.db"


@pytest.fixture
def pg_url():
    """A fresh abplatform database with every migration applied; skipped without Postgres."""
    base = os.environ.get("ABP_TEST_DATABASE_URL")
    if not base:
        pytest.skip("needs Postgres (make up; ABP_TEST_DATABASE_URL)")
    name = f"abp_airflow_test_{uuid.uuid4().hex[:8]}"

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
        for f in sorted(MIGRATIONS.glob("*.sql")):
            psql(url, "-f", str(f))
        yield url
    finally:
        psql(base, "-c", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
