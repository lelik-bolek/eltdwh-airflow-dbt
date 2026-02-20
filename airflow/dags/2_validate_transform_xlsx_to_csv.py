"""
Назначение:
- Читает одобренные XLSX файлы из tmp
- Валидирует файлы на уровне структуры и строк
- Преобразует данные в CSV
- Архивирует исходные XLSX и очищает временные файлы
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable


from datetime import datetime, timedelta
import os
import shutil
import pandas as pd
import json
import re
from zipfile import ZipFile

import sys
sys.path.append("/opt/airflow")
from scripts.csv_utils import enforce_column_types

# -------------------------------------------------------------------
# Конфигурация
# -------------------------------------------------------------------
TMP_LOADING_DIR = Variable.get("TMP_LOADING_DIR")
ARCHIVE_PENDING_DIR = Variable.get("ARCHIVE_PENDING_DIR")
RAW_JSON_DIR = Variable.get("RAW_JSON_DIR")
RAW_CSV_DIR = Variable.get("RAW_CSV_DIR")
ERROR_XLSX_DIR = Variable.get("ERROR_XLSX_DIR")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

# -------------------------------------------------------------------
# Task 1. Чтение XCom
# -------------------------------------------------------------------
def read_xcom(ti):
    payload = ti.xcom_pull(dag_id="v5_precheck_xlsx_intake", task_ids="decide_trigger")
    print("[INFO] XCom from v5_precheck_xlsx_intake:", payload or "No payload")
    return payload

# -------------------------------------------------------------------
# Task 2. Список файлов
# -------------------------------------------------------------------
def list_files(ti):
    os.makedirs(TMP_LOADING_DIR, exist_ok=True)
    files = [f for f in os.listdir(TMP_LOADING_DIR) if f.lower().endswith(".xlsx")]
    print(f"[INFO] Found {len(files)} XLSX files: {files}")
    return files

# -------------------------------------------------------------------
# Task 3. Проверки уровня файла
# -------------------------------------------------------------------
def validate_file_level(ti):
    files = ti.xcom_pull(task_ids="list_files")
    valid_files = []
    os.makedirs(ERROR_XLSX_DIR, exist_ok=True)
    required_cols = ["order_id","order_date","customer_id","customer_name","customer_email",
                     "product_id","product_name","product_category","unit_price","quantity","country","city"]

    for file_name in files:
        src = os.path.join(TMP_LOADING_DIR, file_name)
        print(f"[INFO] Start file-level validation: {file_name}")

        try:
            df = pd.read_excel(src)
        except Exception as e:
            print(f"[ERROR] Cannot read XLSX: {file_name}, error: {e}")
            shutil.move(src, os.path.join(ERROR_XLSX_DIR, file_name))
            continue

        if df.empty:
            print(f"[ERROR] Empty file: {file_name}")
            shutil.move(src, os.path.join(ERROR_XLSX_DIR, file_name))
            continue

        if not all(col in df.columns for col in required_cols):
            print(f"[ERROR] Missing required columns: {file_name}")
            shutil.move(src, os.path.join(ERROR_XLSX_DIR, file_name))
            continue

        if df["order_id"].duplicated().any():
            print(f"[ERROR] Duplicate order_id in file: {file_name}")
            shutil.move(src, os.path.join(ERROR_XLSX_DIR, file_name))
            continue

        valid_files.append(file_name)
        # сохраняем DataFrame для следующего таска
        df_path = os.path.join(TMP_LOADING_DIR, f"{file_name}.pkl")
        df.to_pickle(df_path)

        print(f"[OK] File-level validation passed: {file_name}")

    return valid_files

# -------------------------------------------------------------------
# Task 4. Проверки уровня строк (DAG НЕ падает)
# -------------------------------------------------------------------
def validate_row_level(ti):
    files = ti.xcom_pull(task_ids="validate_file_level") or []
    email_regex = re.compile(r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+")
    today = datetime.today().date()
    row_summary = []

    for file_name in files:
        df_path = os.path.join(TMP_LOADING_DIR, f"{file_name}.pkl")
        df = pd.read_pickle(df_path)

        valid_rows = []
        invalid_count = 0

        for idx, row in df.iterrows():
            row_number = idx + 1
            valid = True

            order_date = pd.to_datetime(row.get("order_date"), errors="coerce")

            if row.get("quantity", 0) <= 0:
                valid = False
            elif row.get("unit_price", 0) <= 0:
                valid = False
            elif not email_regex.match(str(row.get("customer_email", ""))):
                valid = False
            elif pd.isna(order_date):
                valid = False
            elif order_date.date() > today:
                valid = False

            if valid:
                payload = {col: (row[col].isoformat() if isinstance(row[col], pd.Timestamp) else row[col]) for col in df.columns}
                valid_rows.append({
                
                "row_number": row_number,
                "payload": payload
                
                })

            else:
                invalid_count += 1
                print(f"[WARN] Invalid row {row_number} in file {file_name}")

        valid_path = os.path.join(TMP_LOADING_DIR, f"{file_name}_valid.json")
        with open(valid_path, "w", encoding="utf-8") as f:
            json.dump(valid_rows, f, ensure_ascii=False, indent=2)

        row_summary.append(
            {
                "file": file_name,
                "valid_rows": len(valid_rows),
                "invalid_rows": invalid_count
            }
        )

    return row_summary

# -------------------------------------------------------------------
# Task 5. Сохранение в CSV
# -------------------------------------------------------------------
def save_csv(ti):
    summary = ti.xcom_pull(task_ids="validate_row_level") or []
    os.makedirs(RAW_CSV_DIR, exist_ok=True)

    for item in summary:
        file_name = item["file"]
        valid_path = os.path.join(TMP_LOADING_DIR, f"{file_name}_valid.json")

        if not os.path.exists(valid_path) or item["valid_rows"] == 0:
            print(f"[INFO] No valid rows for {file_name}, skipping CSV")
            continue

        with open(valid_path, "r", encoding="utf-8") as f:
            rows = json.load(f)

        load_dttm = datetime.now().isoformat()
        source_file = file_name

        flat_rows = []
        for r in rows:
            payload = r["payload"]
            payload["row_number"] = r["row_number"]
            payload["source_file"] = source_file
            payload["load_dttm"] = load_dttm
            flat_rows.append(payload)

        df = pd.DataFrame(flat_rows)
        df = enforce_column_types(df)  # <-- заменили весь блок приведения типов

        # ------------------------------------------------------------
        # Принудительное приведение типов
        # ------------------------------------------------------------

        # order_date -> TIMESTAMP
        #if "order_date" in df.columns:
        #    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")

        # unit_price -> NUMERIC(12,2)
        #if "unit_price" in df.columns:
        #    df["unit_price"] = (
        #        pd.to_numeric(df["unit_price"], errors="coerce")
        #          .round(2)
        #    )

        # quantity -> INTEGER
        #if "quantity" in df.columns:
        #    df["quantity"] = (
        #        pd.to_numeric(df["quantity"], errors="coerce")
        #          .dropna()
        #          .astype("Int64")
        #    )

        csv_name = os.path.splitext(file_name)[0] + ".csv"
        csv_path = os.path.join(RAW_CSV_DIR, csv_name)

        df.to_csv(csv_path, index=False, encoding="utf-8")
        print(f"[OK] CSV saved: {csv_path}")

# -------------------------------------------------------------------
# Task 6. Архивация XLSX (PENDING)
# -------------------------------------------------------------------
def archive_xlsx_to_pending(ti):
    files = ti.xcom_pull(task_ids="validate_file_level") or []
    os.makedirs(ARCHIVE_PENDING_DIR, exist_ok=True)

    for file_name in files:
        src = os.path.join(TMP_LOADING_DIR, file_name)
        dst = os.path.join(ARCHIVE_PENDING_DIR, file_name)

        if not os.path.exists(src):
            print(f"[WARN] Source file not found, skipping: {file_name}")
            continue

        try:
            shutil.move(src, dst)
            print(f"[OK] XLSX moved to pending: {file_name}")
        except Exception as e:
            print(f"[ERROR] Failed to move {file_name} to pending: {e}")
            raise

# -------------------------------------------------------------------
# Task 7. Удаление исходного файла из tmp
# -------------------------------------------------------------------
def cleanup_all_files(ti):
    files = ti.xcom_pull(task_ids="validate_file_level") or []

    for file_name in files:
        path = os.path.join(TMP_LOADING_DIR, file_name)
        try:
            if os.path.exists(path):
                os.remove(path)
                print(f"[CLEANUP] Removed source file {path}")
        except Exception as e:
            print(f"[CLEANUP_WARN] Cannot remove {path}: {e}")

# -------------------------------------------------------------------
# Cleanup tmp directory (выполняется ВСЕГДА)
# -------------------------------------------------------------------
def cleanup_service_files(ti):
    files = ti.xcom_pull(task_ids="validate_file_level") or []

    for file_name in files:
        paths = [
            os.path.join(TMP_LOADING_DIR, f"{file_name}.pkl"),
            os.path.join(TMP_LOADING_DIR, f"{file_name}_valid.json"),
        ]

        for path in paths:
            try:
                if os.path.exists(path):
                    os.remove(path)
                    print(f"[CLEANUP] Removed service file {path}")
            except Exception as e:
                print(f"[CLEANUP_WARN] Cannot remove {path}: {e}")
                
# -------------------------------------------------------------------
# Task 8. Итоговый summary
# -------------------------------------------------------------------
def summary_log(ti):
    summary = ti.xcom_pull(task_ids="validate_row_level") or []
    total_files = len(summary)
    total_valid = sum(item["valid_rows"] for item in summary)
    total_invalid = sum(item["invalid_rows"] for item in summary)
    print(f"[SUMMARY] Processed {total_files} files")
    print(f"[SUMMARY] Valid rows: {total_valid}")
    print(f"[SUMMARY] Invalid rows: {total_invalid}")

# -------------------------------------------------------------------
# DAG
# -------------------------------------------------------------------
with DAG(
    dag_id="2_validate_transform_xlsx_to_csv",
    max_active_runs=1,
    concurrency=1,
    start_date=datetime(2026, 2, 6),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["ingest", "xlsx"],
) as dag:

    t1 = PythonOperator(task_id="read_xcom", python_callable=read_xcom)
    t2 = PythonOperator(task_id="list_files", python_callable=list_files)
    t3 = PythonOperator(task_id="validate_file_level", python_callable=validate_file_level)
    t4 = PythonOperator(task_id="validate_row_level", python_callable=validate_row_level)
    t5 = PythonOperator(task_id="save_csv", python_callable=save_csv)
    t6 = PythonOperator(task_id="archive_xlsx_to_pending", python_callable=archive_xlsx_to_pending)
    t8 = PythonOperator(task_id="summary_log", python_callable=summary_log)
    cleanup_service = PythonOperator(
        task_id="cleanup_service_files",
        python_callable=cleanup_service_files,
        trigger_rule=TriggerRule.ALL_DONE,
        )

    cleanup_all = PythonOperator(
        task_id="cleanup_all_files",
        python_callable=cleanup_all_files,
        trigger_rule=TriggerRule.ALL_SUCCESS,
        )
        
    trigger_dbt_seed = TriggerDagRunOperator(
    task_id="trigger_dbt_seed",
    trigger_dag_id="3_merge_csv_and_load_raw_orders",
    wait_for_completion=False,
    trigger_rule=TriggerRule.ALL_SUCCESS  # срабатывает только если основной поток успешен
    )
    
    finish = EmptyOperator(task_id="finish")

    t1 >> t2 >> t3 >> t4 >> t5 >> t6 >> t8 >> trigger_dbt_seed >> finish
    
    [t3, t4, t5, t6] >> cleanup_service
    t8 >> cleanup_all

