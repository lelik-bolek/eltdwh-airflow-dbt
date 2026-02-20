from pathlib import Path
import psycopg2
from airflow.hooks.base import BaseHook


def count_csv_rows(csv_path):
    with open(csv_path, "r", encoding="utf-8") as f:
        return sum(1 for _ in f) - 1  # header не считаем


def load_csv_with_row_check(csv_dir, pg_conn_id, **context):
    run_id = context["run_id"]

    conn_cfg = BaseHook.get_connection(pg_conn_id)
    conn = psycopg2.connect(
        host=conn_cfg.host,
        port=conn_cfg.port,
        dbname=conn_cfg.schema,
        user=conn_cfg.login,
        password=conn_cfg.password
    )

    csv_files = sorted(Path(csv_dir).glob("*.csv"))
    if not csv_files:
        print("CSV files not found. DAG finished successfully.")
        return

    for csv_path in csv_files:
        expected_rows = count_csv_rows(csv_path)

        with conn:
            with conn.cursor() as cur:
                try:
                    cur.execute("BEGIN;")

                    with open(csv_path, "r", encoding="utf-8") as f:
                        cur.copy_expert(
                            """
                            COPY staging.raw_orders (
                                order_id,
                                order_date,
                                customer_id,
                                customer_name,
                                customer_email,
                                product_id,
                                product_name,
                                product_category,
                                unit_price,
                                quantity,
                                country,
                                city,
                                row_number,
                                source_file,
                                load_dttm
                            )
                            FROM STDIN
                            WITH (FORMAT csv, HEADER true)

                            """,
                            f
                        )

                    cur.execute(
                        """
                        SELECT COUNT(*)
                        FROM staging.raw_orders
                        WHERE source_file = %s
                        """,
                        (csv_path.name,)
                    )
                    loaded_rows = cur.fetchone()[0]

                    if loaded_rows == 0:
                        print(f"[WARN] {csv_path.name}: loaded_rows = 0")

# ВАЖНО:
# Этот блок выполняется ТОЛЬКО если COPY прошёл успешно.
# Он НЕ ловит ошибки COPY (типы, порядок колонок, права) —
# такие ошибки падают раньше и приводят к ROLLBACK + exception.
#
# Условие ниже означает логическую неконсистентность ПОСЛЕ загрузки:
# - частичная загрузка из-за триггеров/бизнес-логики в БД
# - повторная загрузка того же source_file (сломана идемпотентность)
# - параллельные DAG run с одним CSV
#
# Это пост-контроль целостности.

                    elif loaded_rows != expected_rows:
                        cur.execute(
                            """
                            UPDATE staging.raw_orders
                            SET load_error_flag = true,
                                load_dag_run_id = %s
                            WHERE source_file = %s
                            """,
                            (run_id, csv_path.name)
                        )

                    cur.execute("COMMIT;")

                except Exception:
                    cur.execute("ROLLBACK;")
                    raise

        csv_path.unlink()
