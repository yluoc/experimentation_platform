"""Orchestration steps of the daily analysis, with no Airflow imports (v2, phase 13).

See pipeline/steps.py. Airflow DAGs in airflow/dags/ only wire these functions
into tasks; tests call them directly."""
