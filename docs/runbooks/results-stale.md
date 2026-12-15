# ResultsStale

**Meaning.** A running experiment's newest results come from a pipeline run that finished more than 26 hours ago (24 h between daily runs plus 2 h of slack), and this has lasted 10 minutes. The metric is `abp_results_latest_run_timestamp_seconds{experiment,status}`. The results API computes it from `results` joined with the successful `pipeline_runs` row that wrote them (same `run_date` and input fingerprint). Only experiments with `status="running"` alert. Stopped or imported experiments aren't expected to get new results.

**SLO.** Results for day D are available by 06:00 UTC on D+1 (see DESIGN.md). This alert is the slower backstop: it fires when a whole day's run is missing, even if nothing fired for the failure itself.

## Check

1. Did the daily runs happen?
   ```
   kubectl -n abplatform exec deploy/abp-airflow-scheduler -c airflow-scheduler -- airflow dags list-runs abplatform_daily
   ```
   - No runs: the DAG is paused (`airflow dags unpause abplatform_daily`), or the scheduler is down (`kubectl -n abplatform get pods`).
   - Failed runs: see [pipeline-run-failed.md](pipeline-run-failed.md).
2. Did the runs succeed, but leave out this experiment? Check the run's analysis spec (experiments must be in `experiments` with a primary metric) and that the experiment still gets exposures (the "Kafka records/s" panel).

## Fix

Once the cause is fixed, re-run the missing days:
```
make backfill START=<first missing day> END=<yesterday>     # compose
# on k3d: airflow backfill create inside the scheduler pod, as in deploy/airflow-backfill.sh
```
The alert resolves at the next scrape after a successful run writes the experiment's results.
