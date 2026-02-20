"""
3_merge_csv_and_load_raw_orders

Назначение:
- Собирает CSV файлы в единый файл
- Загружает данные напрямую в staging.raw_orders с проверкой количества строк
- Архивирует исходные XLSX из pending -> success / failed
- Очищает рабочую директорию
- При успехе готов триггерить следующий DAG
"""

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import os
import pandas as pd
import shutil
from zipfile import ZipFile

import sys
sys.path.append("/opt/airflow")
from scripts.load_csv_to_pg import load_csv_with_row_check
from scripts.csv_utils import enforce_column_types

# -------------------------------------------------------------------
# Конфигурация
# -------------------------------------------------------------------
RAW_CSV_DIR = Variable.get("RAW_CSV_DIR")              # /data/raw/csv
WORK_DIR = Variable.get("WORK_DIR")                    # /data/work
ARCHIVE_PENDING_DIR = Variable.get("ARCHIVE_PENDING_DIR")  # /data/archive/pending
ARCHIVE_SUCCESS_DIR = Variable.get("ARCHIVE_SUCCESS_DIR")  # /data/archive/success
ARCHIVE_FAILED_DIR = Variable.get("ARCHIVE_FAILED_DIR")    # /data/archive/failed
MERGED_FILE = "raw_orders_merged.csv"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

# -------------------------------------------------------------------
# Task 1. Список CSV файлов
# -------------------------------------------------------------------
def list_csv_files():
    os.makedirs(RAW_CSV_DIR, exist_ok=True)
    files = sorted(f for f in os.listdir(RAW_CSV_DIR) if f.lower().endswith(".csv"))
    print(f"[INFO] Found {len(files)} CSV files: {files}")
    return files

# -------------------------------------------------------------------
# Task 1.1 ShortCircuit: если файлов нет
# -------------------------------------------------------------------
def has_files(files):
    if not files:
        print("[INFO] No CSV files. DAG finished successfully.")
        return False
    return True

# -------------------------------------------------------------------
# Task 2. Склейка CSV
# -------------------------------------------------------------------
def merge_csv_files(ti):
    files = ti.xcom_pull(task_ids="list_csv_files")
    if not files:
        return None

    os.makedirs(WORK_DIR, exist_ok=True)
    output_path = os.path.join(WORK_DIR, MERGED_FILE)

    dfs = []
    for fname in files:
        path = os.path.join(RAW_CSV_DIR, fname)
        df = pd.read_csv(path)

        dfs.append(df)

    final_df = pd.concat(dfs, ignore_index=True)
    final_df = enforce_column_types(final_df)  # <-- вызов функции

    # ------------------------------------------------------------
    # ЖЁСТКОЕ приведение типов
    # ------------------------------------------------------------

    #if "order_date" in final_df.columns:
    #    final_df["order_date"] = pd.to_datetime(
    #        final_df["order_date"], errors="coerce"
    #    )

    #if "unit_price" in final_df.columns:
    #    final_df["unit_price"] = (
    #        pd.to_numeric(final_df["unit_price"], errors="coerce")
    #          .round(2)
    #    )

    #if "quantity" in final_df.columns:
    #    final_df["quantity"] = (
    #        pd.to_numeric(final_df["quantity"], errors="coerce")
    #          .astype("Int64")
    #    )

    final_df.to_csv(output_path, index=False)

    print(f"[OK] Merged {len(files)} files into {output_path}")
    print(f"[OK] Total rows: {len(final_df)}")
    return output_path

# -------------------------------------------------------------------
# Task 3. Загрузка в PostgreSQL
# -------------------------------------------------------------------
def load_to_postgres(ti, **context):
    merged_csv = ti.xcom_pull(task_ids="merge_csv_files")
    if not merged_csv or not os.path.exists(merged_csv):
        raise FileNotFoundError(f"Merged CSV not found: {merged_csv}")
    
    # передаём директорию WORK_DIR, где лежит merged CSV
    load_csv_with_row_check(
        csv_dir=WORK_DIR,
        pg_conn_id="dwh_postgres",
        **context
    )

# -------------------------------------------------------------------
# Task 4. Архивация XLSX в success/failed
# -------------------------------------------------------------------
def archive_pending_files(success: bool = True):
    src_dir = ARCHIVE_PENDING_DIR
    dst_dir = ARCHIVE_SUCCESS_DIR if success else ARCHIVE_FAILED_DIR
    os.makedirs(dst_dir, exist_ok=True)

    for file_name in os.listdir(src_dir):
        src_path = os.path.join(src_dir, file_name)
        if not os.path.isfile(src_path):
            continue

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        zip_name = f"{os.path.splitext(file_name)[0]}_{timestamp}.zip"
        zip_path = os.path.join(dst_dir, zip_name)

        try:
            with ZipFile(zip_path, "w") as zipf:
                zipf.write(src_path, arcname=file_name)
            os.remove(src_path)
            print(f"[OK] Archived {'success' if success else 'failed'}: {zip_name}")
        except Exception as e:
            print(f"[ERROR] Failed to archive {file_name}: {e}")
            raise

# -------------------------------------------------------------------
# Task 5. Cleanup WORK_DIR
# -------------------------------------------------------------------
def cleanup_files():
    for dir_path in [RAW_CSV_DIR, WORK_DIR]:
        if os.path.exists(dir_path):
            for f in os.listdir(dir_path):
                path = os.path.join(dir_path, f)
                try:
                    if os.path.isfile(path):
                        os.remove(path)
                    elif os.path.isdir(path):
                        shutil.rmtree(path)
                except Exception as e:
                    print(f"[WARN] Could not delete {path}: {e}")
    print("[OK] Cleanup finished")

# -------------------------------------------------------------------
# DAG
# -------------------------------------------------------------------
with DAG(
    dag_id="3_merge_csv_and_load_raw_orders",
    start_date=datetime(2026, 2, 9),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    concurrency=1,
    default_args=default_args,
    tags=["csv", "staging", "postgres"],
) as dag:

    t1 = PythonOperator(
        task_id="list_csv_files",
        python_callable=list_csv_files
    )

    t1_check = ShortCircuitOperator(
        task_id="has_csv_files",
        python_callable=has_files,
        op_args=[t1.output]
    )

    t2 = PythonOperator(
        task_id="merge_csv_files",
        python_callable=merge_csv_files
    )

    t3 = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres
    )

    # Архивация success при всех успехах
    t4_archive_success = PythonOperator(
        task_id="archive_pending_to_success",
        python_callable=archive_pending_files,
        op_args=[True],
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    # Архивация failed если что-то упало
    t4_archive_failed = PythonOperator(
        task_id="archive_pending_to_failed",
        python_callable=archive_pending_files,
        op_args=[False],
        trigger_rule=TriggerRule.ONE_FAILED
    )

    t5_cleanup = PythonOperator(
        task_id="cleanup_files",
        python_callable=cleanup_files,
        trigger_rule=TriggerRule.ALL_DONE
    )
    
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator
    trigger_next = TriggerDagRunOperator(
        task_id="trigger_next_dag",
        trigger_dag_id="4_staging_load_from_stg_raw_orders",
        wait_for_completion=False,
        trigger_rule=TriggerRule.ALL_SUCCESS
    )
    
    finish = EmptyOperator(task_id="finish")

    # -------------------------------------------------------------------
    # Поток
    # -------------------------------------------------------------------
    t1 >> t1_check >> t2 >> t3
    t3 >> [t4_archive_success, t4_archive_failed] >> t5_cleanup >> trigger_next >> finish
