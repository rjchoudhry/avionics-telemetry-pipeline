from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = PROJECT_ROOT / "dbt_avionics"

with DAG(
    dag_id="avionics_telemetry_pipeline",
    start_date=datetime(2026, 12, 14),
    schedule="@daily",
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
    },
) as dag:
    transform_silver = BashOperator(
        task_id="transform_silver",
        bash_command=f"cd {PROJECT_ROOT} && python transform_silver.py"
    )

    dbt_run = BashOperator(
        task_id= "dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir ."
    )

    transform_silver >> dbt_run >> dbt_test