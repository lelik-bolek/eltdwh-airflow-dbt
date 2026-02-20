"""
Назначение:
- DAG триггерится после завершения DAG merge_csv_and_load_raw_orders
- Запускает dbt модели core для загрузки из staging в core (Data Vault)
- Контролирует успешность dbt run
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable

from datetime import datetime, timedelta
import subprocess
import os
import yaml

# -------------------------------------------------------------------
# Конфигурация
# -------------------------------------------------------------------
DBT_PROJECT_DIR = Variable.get("DBT_PROJECT_DIR")     # /opt/airflow/dbt
DBT_PROFILES_DIR = Variable.get("DBT_PROFILES_DIR")   # /opt/airflow/.dbt
NEXT_DAG_ID = "dag_from_"                  # DAG который триггерим после

# выбор профиля подключения к БД
DBT_TARGET = Variable.get("DBT_TARGET")
print(f"[CONFIG] DBT target profile: {DBT_TARGET}")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

# -------------------------------------------------------------------
# DAG
# -------------------------------------------------------------------
with DAG(
    dag_id="6_core_load_from_marts",
    max_active_runs=1,
    concurrency=1,
    start_date=datetime(2026, 2, 10),
    schedule_interval=None,  # запускается по триггеру от DAG 3
    catchup=False,
    default_args=default_args,
    tags=["dbt", "marts", "core_to_marts"],
) as dag:

    # -------------------------------------------------------------------
    # Task: запуск dbt run для слоя marts
    # -------------------------------------------------------------------
    t1 = BashOperator(
        task_id="run_dbt_marts",
        bash_command="""
        echo "[INFO] DBT Project Dir: {{ var.value.DBT_PROJECT_DIR }}"
        echo "[INFO] DBT Profiles Dir: {{ var.value.DBT_PROFILES_DIR }}"
        echo "[INFO] DBT Target: {{ var.value.DBT_TARGET }}"
    
        dbt run \
        --project-dir {{ var.value.DBT_PROJECT_DIR }} \
        --profiles-dir {{ var.value.DBT_PROFILES_DIR }} \
        --target {{ var.value.DBT_TARGET }} \
        --select marts
        """,
    )

    # -------------------------------------------------------------------
    # Trigger DAG для 
    # -------------------------------------------------------------------
    trigger_ = TriggerDagRunOperator(
        task_id="trigger__dag",
        trigger_dag_id=NEXT_DAG_ID,
        wait_for_completion=False  # не ждём завершения
    )
    
    finish = EmptyOperator(task_id="finish")

    t1 >> trigger_ >> finish
