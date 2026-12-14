# PipelineRunFailed

**Meaning.** The newest finished `abplatform_daily` run is marked `failed` in `pipeline_runs` (`abp_pipeline_last_run_success == 0`). Either a blocking check failed (freshness: the newest event hour is more than `ABP_FRESHNESS_MAX_LAG_HOURS` before the end of the day; schema: a required column is missing or null), or a task raised an error. The DAG's `finish` task records the status even when upstream tasks fail (trigger rule `all_done`).

**Impact.** Results for that date weren't written. The dashboard keeps showing the previous day, with its as-of date. Warning-only checks (volume, duplicates, SRM, guardrail) never fail the run.

## Check

1. Which run failed, and which task?
   ```
   kubectl -n abplatform exec statefulset/abp-postgres -- psql -U abp abplatform -c \
     "SELECT id, run_date, status, trigger, finished_at FROM pipeline_runs ORDER BY finished_at DESC NULLS LAST LIMIT 5"
   kubectl -n abplatform exec deploy/abp-airflow-scheduler -c airflow-scheduler -- \
     airflow tasks states-for-dag-run abplatform_daily <run_id>
   ```
2. The check outputs for that day:
   ```
   kubectl -n abplatform exec deploy/abp-airflow-scheduler -c airflow-scheduler -- \
     sh -c 'cat /data/pipeline/date=<day>/checks/*.json'
   ```
3. The failing task's log, under `/data/airflow/logs/dag_id=abplatform_daily/run_id=<run_id>/`.

## Fix

- **Freshness failed:** the sink is behind or stopped (see [sink-consumer-lag.md](sink-consumer-lag.md)), or no events came in at all. Once the data has arrived, re-run the day (`make backfill START=<day> END=<day>` on compose; `airflow dags trigger abplatform_daily -c '{"run_date": "<day>"}'` on k3d). Lowering the limit is only for replays of old data (e.g. the demos use 360 h, D67).
- **Schema failed:** a producer changed the event shape. Fix it, then re-run as above.
- **Task error:** read the traceback. Out-of-memory in `analyze` means DuckDB's limit (`airflow.duckdbMemoryLimit`) or the scheduler pod's memory limit is too low.

The alert resolves at the next scrape after the next run for any date succeeds, because it tracks the newest finished run.
