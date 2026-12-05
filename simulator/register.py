"""Register a simulated run's experiments in Postgres, so the results API and
dashboard can show them (owner, status, dates, variant splits).

    uv run python -m simulator.register --run data/runs/dashboard \
        --config simulator/configs/dashboard.toml --db postgres://...

The simulator plays the assignment service: its snapshot.json is the config
the SDK evaluated, with experiment ids 100, 101, ... that the exposure events
and the `results` rows carry. Real experiments are created through the admin
API (ids from the identity sequence); simulated ones are written here with
the snapshot's ids, so results and experiment rows join (DECISIONS.md D41).

What is written, in one transaction, idempotently:
  layers       upserted by key (ids from the sequence; layer ids are not used
               downstream)
  experiments  upserted by id, status from the run's dates and now(); refused
               if the id or key belongs to an experiment that is not simulated
               (salt not 'sim-...')
  variants, allocations (released at the stop time), one audit_log row each
Afterwards the experiments id sequence is moved past the largest id, so the
admin API never hands out a simulated id.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tomllib
from pathlib import Path


def q(s: str | None) -> str:
    """SQL string literal (or NULL)."""
    if s is None:
        return "NULL"
    return "'" + str(s).replace("'", "''") + "'"


def arr(xs: list[str]) -> str:
    return "ARRAY[" + ",".join(q(x) for x in xs) + "]::text[]"


def build_sql(snapshot: dict, registry: dict, config: dict) -> str:
    reg = {e["experiment_id"]: e for e in registry["experiments"]}
    meta = {e["key"]: e for e in config.get("experiments", [])}
    out = [
        "SET LOCAL client_min_messages = warning;",
        "CREATE TEMP TABLE sim_exp (id bigint, key text) ON COMMIT DROP;",
    ]
    exps = [(layer, e) for layer in snapshot["layers"] for e in layer["experiments"]]
    out.append(
        "INSERT INTO sim_exp VALUES "
        + ",".join(f"({int(e['id'])},{q(e['key'])})" for _, e in exps)
        + ";"
    )
    out.append(
        """DO $$
DECLARE bad text;
BEGIN
  SELECT string_agg(format('%s (id %s)', x.key, x.id), ', ') INTO bad
  FROM experiments x JOIN sim_exp s ON x.id = s.id OR x.key = s.key
  WHERE x.salt NOT LIKE 'sim-%';
  IF bad IS NOT NULL THEN
    RAISE EXCEPTION 'experiments % were created through the admin API; '
      'not overwriting them with simulated ones', bad;
  END IF;
END $$;"""
    )
    for layer in snapshot["layers"]:
        out.append(
            f"INSERT INTO layers (key, salt, description) VALUES ({q(layer['key'])}, "
            f"{q(layer['salt'])}, 'simulated (simulator/register.py)') "
            "ON CONFLICT (key) DO UPDATE SET description = EXCLUDED.description;"
        )
    for layer, e in exps:
        eid = int(e["id"])
        r = reg[eid]
        m = meta.get(e["key"], {})
        started, stopped = q(r["started_at"]), q(r.get("stopped_at"))
        status = (
            f"CASE WHEN {stopped}::timestamptz <= now() THEN 'stopped' ELSE 'running' END"
            if r.get("stopped_at")
            else "'running'"
        )
        stopped_col = (
            f"CASE WHEN {stopped}::timestamptz <= now() THEN {stopped}::timestamptz END"
            if r.get("stopped_at")
            else "NULL"
        )
        guardrails = arr(r["guardrails"]) if "guardrails" in r else "DEFAULT"
        out.append(
            f"""INSERT INTO experiments (id, key, layer_id, salt, unit_type, status, owner,
  description, hypothesis, primary_metric, guardrails, started_at, stopped_at)
OVERRIDING SYSTEM VALUE
VALUES ({eid}, {q(e["key"])}, (SELECT id FROM layers WHERE key = {q(layer["key"])}),
  {q(e["salt"])}, {q(e.get("unitType", "user_id"))}, {status},
  {q(m.get("owner", "simulator"))}, {q(m.get("description", ""))},
  {q(m.get("hypothesis", ""))}, {q(r.get("primary_metric"))}, {guardrails},
  {started}, {stopped_col})
ON CONFLICT (id) DO UPDATE SET key = EXCLUDED.key, layer_id = EXCLUDED.layer_id,
  salt = EXCLUDED.salt, unit_type = EXCLUDED.unit_type, status = EXCLUDED.status,
  owner = EXCLUDED.owner, description = EXCLUDED.description,
  hypothesis = EXCLUDED.hypothesis, primary_metric = EXCLUDED.primary_metric,
  guardrails = EXCLUDED.guardrails, started_at = EXCLUDED.started_at,
  stopped_at = EXCLUDED.stopped_at, updated_at = now();"""
        )
        out.append(f"DELETE FROM variants WHERE experiment_id = {eid};")
        out.append(f"DELETE FROM allocations WHERE experiment_id = {eid};")
        for v in e["variants"]:
            out.append(
                "INSERT INTO variants (experiment_id, key, is_control, split) VALUES "
                f"({eid}, {q(v['key'])}, {str(bool(v.get('isControl', False))).lower()}, "
                f"int4range({int(v['split']['start'])}, {int(v['split']['end'])}));"
            )
        for a in e["allocation"]:
            out.append(
                "INSERT INTO allocations "
                "(experiment_id, layer_id, buckets, created_at, released_at) "
                f"SELECT {eid}, layer_id, int4range({int(a['start'])}, {int(a['end'])}), "
                f"started_at, stopped_at FROM experiments WHERE id = {eid};"
            )
        out.append(
            "INSERT INTO audit_log (actor, action, entity_type, entity_id, after) VALUES "
            f"('simulator', 'experiment.register_simulated', 'experiment', {eid}, "
            f"{q(json.dumps({'key': e['key'], 'snapshot': e}))}::jsonb);"
        )
    out.append(
        "SELECT setval(pg_get_serial_sequence('experiments', 'id'), "
        "(SELECT max(id) FROM experiments));"
    )
    return "\n".join(out) + "\n"


def register(run: Path, config: Path, database_url: str) -> list[str]:
    snapshot = json.loads((run / "snapshot.json").read_text())
    registry = json.loads((run / "experiments.json").read_text())
    with open(config, "rb") as f:
        cfg = tomllib.load(f)
    sql = build_sql(snapshot, registry, cfg)
    p = subprocess.run(
        ["psql", database_url, "-X", "-q", "-v", "ON_ERROR_STOP=1", "--single-transaction"],
        input=sql,
        text=True,
        capture_output=True,
        check=False,
    )
    if p.returncode != 0:
        raise RuntimeError(f"psql failed: {p.stderr.strip()}")
    return [e["key"] for layer in snapshot["layers"] for e in layer["experiments"]]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m simulator.register", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)  # fmt: skip
    p.add_argument("--run", required=True, type=Path, help="simulator --out directory")
    p.add_argument("--config", required=True, type=Path, help="the TOML the run was made from")
    p.add_argument("--db", required=True, help="Postgres URL")
    a = p.parse_args(argv)
    try:
        keys = register(a.run, a.config, a.db)
    except RuntimeError as e:
        print(f"register: {e}", file=sys.stderr)
        return 1
    print(f"registered {len(keys)} simulated experiment(s): {', '.join(keys)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
