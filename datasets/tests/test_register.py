"""datasets.register: SQL shape, and against Postgres (ABP_TEST_DATABASE_URL)."""

from __future__ import annotations

import subprocess

from datasets.experiments import EXPERIMENTS
from datasets.register import build_sql, main


def psql(url: str, sql: str) -> str:
    return subprocess.run(
        ["psql", url, "-X", "-q", "-tA", "-v", "ON_ERROR_STOP=1", "-c", sql],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def test_sql_marks_imported_and_stopped():
    sql = build_sql(list(EXPERIMENTS.values()))
    for x in EXPERIMENTS.values():
        assert f"VALUES ({x.experiment_id}, '{x.key}'" in sql
    assert sql.count("'imported', ARRAY[") == 3
    assert "'stopped'" in sql and "are not imported datasets" in sql


def test_register_is_idempotent_and_read_only(pg_url):
    assert main(["--db", pg_url]) == 0
    assert main(["--db", pg_url]) == 0  # again: same state
    got = psql(
        pg_url,
        "SELECT id, key, status, source, array_to_string(metrics, ',') "
        "FROM experiments ORDER BY id",
    )
    assert got.splitlines() == [
        "900|hillstrom|stopped|imported|spend,visit,conversion,conversion_per_visit",
        "901|cookie_cats|stopped|imported|active_d7,active_d1,gamerounds",
        "902|criteo_uplift|stopped|imported|visit,conversion,conversion_per_visit",
    ]
    assert psql(
        pg_url,
        "SELECT string_agg(key || ':' || split::text, ' ' ORDER BY key) "
        "FROM variants WHERE experiment_id = 902",
    ) == ("control:[0,1500) treatment:[1500,10000)")
    # The registry the pipeline reads (ABP_REGISTRY=postgres) has the metric lists.
    from orchestration import registry

    specs = {s.key: s for s in registry.load(registry.POSTGRES, pg_url)}
    assert specs["cookie_cats"].metrics == ("active_d7", "active_d1", "gamerounds")


def test_register_refuses_to_overwrite_a_native_experiment(pg_url):
    psql(pg_url, "INSERT INTO layers (key, salt) VALUES ('l', 'l')")
    psql(
        pg_url,
        "INSERT INTO experiments (id, key, layer_id, salt, unit_type, status, owner) "
        "OVERRIDING SYSTEM VALUE VALUES "
        "(900, 'mine', (SELECT id FROM layers WHERE key = 'l'), 's', 'user_id', 'draft', 'me')",
    )
    assert main(["--db", pg_url, "hillstrom"]) == 1
    assert (
        psql(pg_url, "SELECT key || '|' || source FROM experiments WHERE id = 900") == "mine|native"
    )
