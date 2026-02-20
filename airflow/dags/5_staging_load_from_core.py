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
NEXT_DAG_ID = "6_core_load_from_marts"                  # DAG который триггерим после core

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
    dag_id="5_staging_load_from_core",
    max_active_runs=1,
    concurrency=1,
    start_date=datetime(2026, 2, 10),
    schedule_interval=None,  # запускается по триггеру от DAG 3
    catchup=False,
    default_args=default_args,
    #execution_timeout=timedelta(minutes=1),
    tags=["dbt", "core", "staging_to_core"],
) as dag:

    # -------------------------------------------------------------------
    # Task: запуск dbt run для слоя staging
    # -------------------------------------------------------------------
    t1 = BashOperator(
        task_id="run_dbt_core",
        bash_command="""
        echo "[INFO] DBT Project Dir: {{ var.value.DBT_PROJECT_DIR }}"
        echo "[INFO] DBT Profiles Dir: {{ var.value.DBT_PROFILES_DIR }}"
        echo "[INFO] DBT Target: {{ var.value.DBT_TARGET }}"
    
        dbt run \
        --project-dir {{ var.value.DBT_PROJECT_DIR }} \
        --profiles-dir {{ var.value.DBT_PROFILES_DIR }} \
        --target {{ var.value.DBT_TARGET }} \
        --select core
        """,
    )

    # -------------------------------------------------------------------
    # Trigger DAG для marts
    # -------------------------------------------------------------------
    trigger_marts = TriggerDagRunOperator(
        task_id="trigger_marts_dag",
        trigger_dag_id=NEXT_DAG_ID,
        wait_for_completion=False  # не ждём завершения
    )
    
    finish = EmptyOperator(task_id="finish")

    t1 >> trigger_marts >> finish
