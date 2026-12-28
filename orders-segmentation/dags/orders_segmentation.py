"""Сегментация покупателей: CSV -> Raw -> ODS -> DDS -> PySpark -> проверки -> витрина."""

import csv
import hashlib
import io
from datetime import timedelta
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, task

DATA_DIR = Path("/opt/airflow/data")
SQL_DIR = Path(__file__).parent / "sql"
COLUMNS = ["order_id", "customer_id", "order_date", "amount_rub", "status"]

# Общие параметры SQL: все границы окон считаются от as_of
SQL_PARAMS = {
    "as_of": "{{ params.as_of }}",
    "history_start": "{{ macros.ds_add(params.as_of, -90) }}",
    "outcome_end": "{{ macros.ds_add(params.as_of, 31) }}",
    "export_start": "2026-07-03",
    "export_end": "2026-10-31",
    "data_version": "{{ ti.xcom_pull(task_ids='load_raw') }}",
    "run_id": "{{ run_id }}",
}


@task
def load_raw(source_file: str) -> str:
    """Загружает все строки файла без изменений и возвращает версию данных."""
    content = (DATA_DIR / source_file).read_bytes()
    data_version = hashlib.sha256(content).hexdigest()

    rows = csv.reader(io.StringIO(content.decode("utf-8-sig"), newline=""))
    if (header := next(rows)) != COLUMNS:
        raise AirflowFailException(f"Неожиданный заголовок {source_file}: {header}")

    buffer = io.StringIO()
    writer = csv.writer(buffer, quoting=csv.QUOTE_ALL)
    for row in rows:
        if len(row) != len(COLUMNS):
            raise AirflowFailException(f"{source_file}, строка {rows.line_num}: полей {len(row)}")
        writer.writerow([data_version, rows.line_num, *row])
    buffer.seek(0)

    with PostgresHook("dwh").get_conn() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM raw.orders WHERE data_version = %s", (data_version,))
        cur.copy_expert("COPY raw.orders FROM STDIN WITH (FORMAT csv)", buffer)
        print(f"{source_file}: загружено строк {cur.rowcount}, версия {data_version}")
    return data_version


@task
def run_checks(stage: str, sql_params: dict) -> None:
    """Сохраняет число нарушений по каждому правилу и останавливает DAG, если они есть."""
    with PostgresHook("dwh").get_conn() as conn, conn.cursor() as cur:
        cur.execute((SQL_DIR / f"checks_{stage}.sql").read_text(encoding="utf-8"), sql_params)
        results = cur.fetchall()
        cur.executemany(
            """
            INSERT INTO dq.check_results (run_id, rule, violations, details)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (run_id, rule) DO UPDATE
            SET violations = excluded.violations, details = excluded.details, checked_at = now()
            """,
            [(sql_params["run_id"], *result) for result in results],
        )

    # Счётчики уже зафиксированы, ошибка их не откатит
    for rule, violations, _ in results:
        print(f"{rule}: {violations}")
    if failed := [result for result in results if result[1]]:
        raise AirflowFailException(f"Публикация остановлена, нарушения: {failed}")


def run_sql(name: str) -> SQLExecuteQueryOperator:
    return SQLExecuteQueryOperator(
        task_id=name, conn_id="dwh", sql=f"sql/{name}.sql", parameters=SQL_PARAMS
    )


@dag(
    schedule=None,
    # Слои ODS, DDS и STG общие, поэтому запуски идут строго по одному
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=10)},
    params={
        "as_of": Param("2026-10-01", type="string", format="date"),
        "source_file": Param("orders.csv", type="string", pattern=r"^[\w-]+\.csv$"),
    },
    doc_md=__doc__,
)
def orders_segmentation():
    train_segments = BashOperator(
        task_id="train_segments",
        bash_command=(
            "spark-submit --master 'local[2]' --jars /usr/share/java/postgresql.jar "
            "/opt/airflow/jobs/train_segments.py "
            f"--as-of {SQL_PARAMS['as_of']} --history-start {SQL_PARAMS['history_start']}"
        ),
    )

    (
        load_raw("{{ params.source_file }}")
        >> run_checks.override(task_id="check_raw")("raw", SQL_PARAMS)
        >> run_sql("build_ods")
        >> run_sql("build_dds")
        >> run_checks.override(task_id="check_dds")("dds", SQL_PARAMS)
        >> train_segments
        >> run_sql("build_mart")
        >> run_checks.override(task_id="check_mart")("mart", SQL_PARAMS)
        >> run_sql("publish")
    )


orders_segmentation()
