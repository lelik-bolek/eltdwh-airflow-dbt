"""
DAG: v4_precheck_xlsx_intake

Назначение:
- Каждую минуту проверяет входную директорию
- Если файлов нет — DAG завершается SUCCESS
- Если есть файлы:
  - классифицирует
  - проверяет идемпотентность
  - при необходимости триггерит ingest_xlsx
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python_operator import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable

from datetime import datetime, timedelta
import os
import shutil

# -------------------------------------------------------------------
# Конфигурация
# -------------------------------------------------------------------
LANDING_XLSX_DIR = Variable.get("LANDING_XLSX_DIR")
ERROR_XLSX_DIR = Variable.get("ERROR_XLSX_DIR")
TMP_LOADING_DIR = Variable.get("TMP_LOADING_DIR")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

# -------------------------------------------------------------------
# Task 1. Сканирование landing-директории
# -------------------------------------------------------------------
def scan_landing_dir():
    payload = {
        "found": [],
        "xlsx_valid": [],
        "moved_to_error": [],
        "triggered": []
    }

    if not os.path.exists(LANDING_XLSX_DIR):
        print(f"[WARN] Landing directory does not exist: {LANDING_XLSX_DIR}")
        return payload

    files = [
        f for f in os.listdir(LANDING_XLSX_DIR)
        if os.path.isfile(os.path.join(LANDING_XLSX_DIR, f))
    ]

    payload["found"] = files

    print(f"[INFO] Found {len(files)} files:")
    for f in files:
        print(f"  - {f}")

    return payload

# -------------------------------------------------------------------
# Task 2. Проверка: есть ли файлы
# -------------------------------------------------------------------
def branch_on_files(**context):
    payload = context["ti"].xcom_pull(task_ids="scan_landing_dir")
    file_count = len(payload.get("found", []))

    if file_count == 0:
        print("[INFO] No files found. DAG will finish successfully.")
        return "finish_no_files"

    print(f"[INFO] {file_count} files found. Continue processing.")
    return "classify_and_move_files"

# -------------------------------------------------------------------
# Task 3. Классификация файлов
# -------------------------------------------------------------------
def classify_and_move_files(ti):
    payload = ti.xcom_pull(task_ids="scan_landing_dir")

    os.makedirs(TMP_LOADING_DIR, exist_ok=True)
    os.makedirs(ERROR_XLSX_DIR, exist_ok=True)

    for file_name in payload["found"]:
        src = os.path.join(LANDING_XLSX_DIR, file_name)

        if not os.path.exists(src):
            continue

        if file_name.lower().endswith(".xlsx"):
            shutil.move(src, os.path.join(TMP_LOADING_DIR, file_name))
            payload["xlsx_valid"].append(file_name)
            print(f"[OK] XLSX moved to tmp: {file_name}")
        else:
            shutil.move(src, os.path.join(ERROR_XLSX_DIR, file_name))
            payload["moved_to_error"].append(file_name)
            print(f"[ERROR] Non-XLSX moved to error: {file_name}")

    return payload

# -------------------------------------------------------------------
# Task 4. Идемпотентность
# -------------------------------------------------------------------
def check_idempotency(ti):
    """
    Проверяет, не загружены ли уже эти файлы
    """
    payload = ti.xcom_pull(task_ids="classify_and_move_files")

    if not payload["xlsx_valid"]:
        print("[INFO] No XLSX files to check")
        return payload

    hook = PostgresHook(postgres_conn_id="dwh_postgres")

    sql = """
        SELECT 1
        FROM staging.raw_orders
        WHERE source_file = %s
        LIMIT 1
    """

    remaining = []

    for file_name in payload["xlsx_valid"]:
        src = os.path.join(TMP_LOADING_DIR, file_name)
        exists = hook.get_first(sql, parameters=(file_name,))

        if exists:
            print(f"[INFO] Already processed: {file_name}")
            shutil.move(src, os.path.join(ERROR_XLSX_DIR, file_name))
            payload["moved_to_error"].append(file_name)
        else:
            remaining.append(file_name)

    payload["xlsx_valid"] = remaining
    return payload

# -------------------------------------------------------------------
# Task 5. Решение о триггере
# -------------------------------------------------------------------
def decide_trigger(ti):
    payload = ti.xcom_pull(task_ids="check_idempotency")

    if not payload["xlsx_valid"]:
        print("[INFO] Nothing to ingest")
        # return payload
        return "finish_no_files"

    payload["triggered"] = payload["xlsx_valid"]
    print("[INFO] Approved for ingest:", payload["triggered"])
    # return payload
    return "trigger_ingest_xlsx"

# -------------------------------------------------------------------
# DAG
# -------------------------------------------------------------------
with DAG(
    dag_id="1_precheck_xlsx_intake",
    max_active_runs=1,   # один run одновременно
    concurrency=1,       # максимум одновременных задач
    start_date=datetime(2026, 2, 6),
    schedule_interval=timedelta(minutes=1),
    catchup=False,
    default_args=default_args,
    tags=["precheck", "xlsx"],
) as dag:

    t1 = PythonOperator(
    task_id="scan_landing_dir",
    python_callable=scan_landing_dir,
    )

    t2 = BranchPythonOperator(
        task_id="branch_if_files_exist",
        python_callable=branch_on_files,
    )

    t3 = PythonOperator(
        task_id="classify_and_move_files",
        python_callable=classify_and_move_files,
    )

    t4 = PythonOperator(
        task_id="check_idempotency",
        python_callable=check_idempotency,
    )

    t5 = BranchPythonOperator(
        task_id="decide_trigger",
        python_callable=decide_trigger,
    )

    finish_no_files = EmptyOperator(
        task_id="finish_no_files"
    )

    trigger_ingest = TriggerDagRunOperator(
        task_id="trigger_ingest_xlsx",
        trigger_dag_id="2_validate_transform_xlsx_to_csv",
        wait_for_completion=False,
    )

t1 >> t2
t2 >> finish_no_files
t2 >> t3 >> t4 >> t5
t5 >> finish_no_files
t5 >> trigger_ingest
