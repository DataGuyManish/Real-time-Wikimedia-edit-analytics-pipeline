from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

RUN = "cd /opt/pipeline/spark && /opt/pipeline/venv/bin/python batch_job.py "

with DAG(
    dag_id="wiki_daily",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
) as dag:
    check = BashOperator(task_id="quality_check", bash_command=RUN + "check")
    load = BashOperator(task_id="load_postgres", bash_command=RUN + "load")
    check >> load
