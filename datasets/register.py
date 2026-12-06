"""Register the imported datasets as experiments in Postgres.

    python -m datasets register --db postgres://... [hillstrom cookie_cats criteo_uplift]

Each dataset becomes one experiment with ``source = 'imported'`` (migration
0005), its real arms with the *intended* split, its own layer
(``imported-<key>``), status ``stopped`` with the synthetic start and stop
times, and its metric list. The admin API refuses any change to it, and as a
stopped experiment it is never in a published config, so no SDK evaluates
it. Ids are fixed (900–902) so results rows join; registering is idempotent
and refuses to overwrite an experiment with the same id or key that is not
imported.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys

from datasets.experiments import EXPERIMENTS, ImportedExperiment


def q(s: str | None) -> str:
    return "NULL" if s is None else "'" + str(s).replace("'", "''") + "'"


def arr(xs) -> str:
    return "ARRAY[" + ",".join(q(x) for x in xs) + "]::text[]"


def build_sql(exps: list[ImportedExperiment]) -> str:
    out = [
        "SET LOCAL client_min_messages = warning;",
        "CREATE TEMP TABLE imp (id bigint, key text) ON COMMIT DROP;",
        "INSERT INTO imp VALUES " + ",".join(f"({x.experiment_id},{q(x.key)})" for x in exps) + ";",
        """DO $$
DECLARE bad text;
BEGIN
  SELECT string_agg(format('%s (id %s)', x.key, x.id), ', ') INTO bad
  FROM experiments x JOIN imp i ON x.id = i.id OR x.key = i.key
  WHERE x.source <> 'imported';
  IF bad IS NOT NULL THEN
    RAISE EXCEPTION 'experiments % are not imported datasets; not overwriting them', bad;
  END IF;
END $$;""",
    ]
    for x in exps:
        layer = f"imported-{x.key}".replace("_", "-")
        start, stop = q(x.started_at.isoformat()), q(x.stopped_at.isoformat())
        out += [
            f"INSERT INTO layers (key, salt, description) VALUES ({q(layer)}, "
            f"{q('imported-' + x.key)}, 'imported dataset {x.key} (datasets/register.py)') "
            "ON CONFLICT (key) DO NOTHING;",
            f"""INSERT INTO experiments (id, key, layer_id, salt, unit_type, status, owner,
  description, hypothesis, primary_metric, guardrails, started_at, stopped_at, source, metrics)
OVERRIDING SYSTEM VALUE
VALUES ({x.experiment_id}, {q(x.key)}, (SELECT id FROM layers WHERE key = {q(layer)}),
  {q("imported-" + x.key)}, 'user_id', 'stopped', 'datasets', {q(x.description)}, {q(x.hypothesis)},
  {q(x.primary_metric)}, ARRAY[]::text[], {start}, {stop}, 'imported', {arr(x.metrics)})
ON CONFLICT (id) DO UPDATE SET key = EXCLUDED.key, layer_id = EXCLUDED.layer_id,
  description = EXCLUDED.description, hypothesis = EXCLUDED.hypothesis,
  primary_metric = EXCLUDED.primary_metric, guardrails = EXCLUDED.guardrails,
  started_at = EXCLUDED.started_at, stopped_at = EXCLUDED.stopped_at,
  metrics = EXCLUDED.metrics, updated_at = now();""",
            f"DELETE FROM variants WHERE experiment_id = {x.experiment_id};",
            f"DELETE FROM allocations WHERE experiment_id = {x.experiment_id};",
        ]
        for a in x.arms:
            out.append(
                "INSERT INTO variants (experiment_id, key, is_control, split) VALUES "
                f"({x.experiment_id}, {q(a.key)}, {str(a.is_control).lower()}, "
                f"int4range({a.buckets[0]}, {a.buckets[1]}));"
            )
        out += [
            "INSERT INTO allocations (experiment_id, layer_id, buckets, created_at, released_at) "
            f"SELECT id, layer_id, int4range(0, 10000), started_at, stopped_at "
            f"FROM experiments WHERE id = {x.experiment_id};",
            "INSERT INTO audit_log (actor, action, entity_type, entity_id, after) VALUES "
            f"('datasets', 'experiment.register_imported', 'experiment', {x.experiment_id}, "
            f"{q(json.dumps(x.registry_entry()))}::jsonb);",
        ]
    out.append(
        "SELECT setval(pg_get_serial_sequence('experiments', 'id'), "
        "(SELECT max(id) FROM experiments));"
    )
    return "\n".join(out) + "\n"


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m datasets register")
    p.add_argument("keys", nargs="*", default=list(EXPERIMENTS))
    p.add_argument("--db", required=True)
    a = p.parse_args(argv)
    sql = build_sql([EXPERIMENTS[k] for k in a.keys])
    r = subprocess.run(
        ["psql", a.db, "-X", "-q", "-v", "ON_ERROR_STOP=1", "--single-transaction"],
        input=sql,
        text=True,
        capture_output=True,
        check=False,
    )
    if r.returncode != 0:
        print(f"register: psql failed: {r.stderr.strip()}", file=sys.stderr)
        return 1
    print(f"registered {len(a.keys)} imported experiment(s): {', '.join(a.keys)}")
    return 0
