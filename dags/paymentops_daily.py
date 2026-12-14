"""Install paymentops on scheduler and workers before enabling this DAG."""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from paymentops.batch import scheduled


with DAG(
    dag_id="paymentops_daily",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=3)},
    tags=["payments", "reconciliation"],
) as dag:
    PythonOperator(
        task_id="reconcile_and_export",
        python_callable=scheduled,
        op_kwargs={"run_key": "{{ data_interval_end | ds_nodash }}"},
    )
