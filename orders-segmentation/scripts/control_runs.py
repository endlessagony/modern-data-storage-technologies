"""Три контрольных запуска DAG и их сверка. Все доказательства сохраняются в results/."""

import csv
import json
import math
import subprocess
import time
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path

HOME = Path("/opt/airflow")
DATA, RESULTS, SQL = HOME / "data", HOME / "results", HOME / "sql"
DAG_ID, AS_OF = "orders_segmentation", "2026-10-01"
HISTORY_START, OUTCOME_END = "2026-07-03", "2026-11-01"
# Суммы double зависят от порядка сложения разделов, поэтому допускаем расхождение в последних знаках
REL_TOL = 1e-9

CUSTOMERS_SQL = f"""
SELECT customer_id, k, segment, recency_days, frequency, monetary_rub, october_orders, october_revenue_rub,
       algorithm, data_version
FROM mart.customer_segments WHERE as_of = '{AS_OF}' ORDER BY customer_id"""
MODELS_SQL = f"""
SELECT m.k, m.is_selected, m.sse, m.silhouette, m.algorithm, m.data_version, m.params,
       (SELECT jsonb_object_agg(segment, customers) FROM mart.segment_sizes s
        WHERE s.as_of = m.as_of AND s.k = m.k) AS sizes
FROM mart.model_results m WHERE m.as_of = '{AS_OF}' ORDER BY m.k"""


def sh(*command: str) -> str:
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True).stdout


def psql(*options: str) -> str:
    return sh("psql", "-X", "-v", "ON_ERROR_STOP=1", *options)


def log_fragments(run_id: str) -> str:
    """Сообщения самих задач по времени, без служебных записей Airflow и Spark."""
    marks = ("загружено строк", "Клиентов в когорте", "SSE=", "Выбрана модель", "raw_", "ods_", "dds_", "mart_", "model_")
    fragments = []
    for path in (HOME / "logs" / f"dag_id={DAG_ID}" / f"run_id={run_id}").rglob("*.log"):
        task_id = path.parent.name.removeprefix("task_id=")
        for line in path.read_text().splitlines():
            record = json.loads(line)
            messages = [record["event"], *(e["exc_value"] for e in record.get("error_detail") or [])]
            # Многострочные сообщения содержат тексты SQL, они уже есть в dags/sql
            fragments += [
                (record["timestamp"], task_id, message)
                for message in messages
                if "\n" not in message and any(mark in message for mark in marks)
            ]
    return "".join(f"{timestamp} [{task_id}] {message}\n" for timestamp, task_id, message in sorted(fragments))


def run_dag(number: int, source_file: str, expected_state: str) -> str:
    run_id = f"control_{number}_{datetime.now():%Y%m%dT%H%M%S}"
    conf = json.dumps({"as_of": AS_OF, "source_file": source_file})
    sh("airflow", "dags", "trigger", DAG_ID, "--run-id", run_id, "--conf", conf)

    state = None
    while state not in ("success", "failed"):
        time.sleep(5)
        runs = json.loads(sh("airflow", "dags", "list-runs", DAG_ID, "-o", "json"))
        state = next(run["state"] for run in runs if run["run_id"] == run_id)
    assert state == expected_state, f"{run_id}: {state}, ожидалось {expected_state}"

    out = RESULTS / f"run_{number}"
    out.mkdir(exist_ok=True)
    states = sh("airflow", "tasks", "states-for-dag-run", DAG_ID, run_id, "-o", "table")
    checks = psql("-c", f"SELECT rule, violations, details FROM dq.check_results WHERE run_id = '{run_id}' ORDER BY checked_at, rule")
    (out / "task_states.txt").write_text(states)
    (out / "checks.txt").write_text(checks)
    (out / "verify_mart.txt").write_text(psql("-x", "-v", f"as_of={AS_OF}", "-f", str(SQL / "verify_mart.sql")))
    (out / "customers.csv").write_text(psql("--csv", "-c", CUSTOMERS_SQL))
    (out / "models.csv").write_text(psql("--csv", "-c", MODELS_SQL))

    (out / "log_fragments.txt").write_text(log_fragments(run_id))
    print(states, checks, sep="\n")
    return run_id


def read(number: int, name: str) -> list[dict]:
    with open(RESULTS / f"run_{number}" / f"{name}.csv", newline="") as file:
        return list(csv.DictReader(file))


def recompute_from_csv() -> dict[int, tuple]:
    """R, F, M и октябрь на чистом Python, без PostgreSQL и Spark."""
    with open(DATA / "orders.csv", newline="") as file:
        orders = {tuple(row.values()) for row in csv.DictReader(file)}
    history, october = defaultdict(list), defaultdict(list)
    for _, customer, day, amount, status in orders:
        if status == "paid" and HISTORY_START <= day < AS_OF:
            history[int(customer)].append((date.fromisoformat(day), int(amount)))
        if status == "paid" and AS_OF <= day < OUTCOME_END:
            october[int(customer)].append(int(amount))
    return {
        customer: (
            (date.fromisoformat(AS_OF) - max(day for day, _ in rows)).days,
            len(rows),
            sum(amount for _, amount in rows),
            len(october[customer]),
            sum(october[customer]),
        )
        for customer, rows in history.items()
    }


def mart_values(row: dict) -> tuple:
    fields = ("recency_days", "frequency", "monetary_rub", "october_orders", "october_revenue_rub")
    return tuple(int(row[field]) for field in fields)


def check_against_csv() -> str:
    expected = recompute_from_csv()
    actual = {int(row["customer_id"]): mart_values(row) for row in read(1, "customers")}
    assert actual == expected
    samples = [
        ("купил вчера (R = 1)", min(c for c, v in expected.items() if v[0] == 1)),
        ("нет оплат в октябре", min(c for c, v in expected.items() if v[3] == 0)),
        ("несколько оплат в октябре", min(c for c, v in expected.items() if v[3] > 1)),
    ]
    lines = ["| Клиент | Почему выбран | Источник | R | F | M | Заказы в октябре | Выручка в октябре |",
             "|---|---|---|---|---|---|---|---|"]
    for reason, customer in samples:
        for source, values in (("CSV", expected[customer]), ("витрина", actual[customer])):
            lines.append(f"| {customer} | {reason} | {source} | " + " | ".join(map(str, values)) + " |")
    lines.append(f"\nПолное сравнение: {len(expected)} клиентов из CSV, {len(actual)} в витрине, расхождений 0.")
    return "\n".join(lines)


def compare_runs() -> str:
    first = {row["customer_id"]: row for row in read(1, "customers")}
    second_rows = read(2, "customers")
    second = {row["customer_id"]: row for row in second_rows}
    assert len(second_rows) == len(second), "дубли клиентов"
    assert first.keys() == second.keys()

    # Номера сегментов могут поменяться местами: требуем взаимно однозначное соответствие
    mapping = {(row["segment"], second[c]["segment"]) for c, row in first.items()}
    assert len(mapping) == len({a for a, _ in mapping}) == len({b for _, b in mapping})
    for customer, row in first.items():
        assert {**row, "segment": None} == {**second[customer], "segment": None}

    lines = [f"Клиентов: {len(first)} и {len(second)}, дублей 0, различий в значениях 0.",
             "Соответствие номеров сегментов: "
             + ", ".join(f"{a} → {b}" for a, b in sorted(mapping)) + ".",
             f"Допуск для метрик: относительный {REL_TOL}.", "",
             "| k | Метрика | Запуск 1 | Запуск 2 | Относительная разница |", "|---|---|---|---|---|"]
    models_1, models_2 = read(1, "models"), read(2, "models")
    assert [m["k"] for m in models_1] == [m["k"] for m in models_2] == ["2", "4"]
    for a, b in zip(models_1, models_2):
        assert a["is_selected"] == b["is_selected"]
        assert sorted(json.loads(a["sizes"]).values()) == sorted(json.loads(b["sizes"]).values())
        for metric in ("sse", "silhouette"):
            x, y = float(a[metric]), float(b[metric])
            assert math.isclose(x, y, rel_tol=REL_TOL)
            lines.append(f"| {a['k']} | {metric} | {x!r} | {y!r} | {abs(x - y) / abs(x):.1e} |")
    return "\n".join(lines)


def make_conflict_file() -> None:
    source = (DATA / "orders.csv").read_text(encoding="utf-8")
    order_id, customer_id, order_date, amount, status = source.splitlines()[1].split(",")
    bad_row = f"{order_id},{customer_id},{order_date},{int(amount) + 1},{status}\n"
    (DATA / "orders_conflict.csv").write_text(source.rstrip("\n") + "\n" + bad_row, encoding="utf-8")


def compare_after_failure() -> str:
    lines = []
    # Снимок после сбоя сравнивается побайтно, verify_mart включает run_id публикации
    for name in ("customers.csv", "models.csv", "verify_mart.txt"):
        same = (RESULTS / "run_2" / name).read_bytes() == (RESULTS / "run_3" / name).read_bytes()
        assert same, f"{name} изменился после запуска 3"
        lines.append(f"- `{name}`: побайтно совпадает с запуском 2")
    return "\n".join(lines)


def main() -> None:
    run_1 = run_dag(1, "orders.csv", "success")
    csv_check = check_against_csv()
    run_2 = run_dag(2, "orders.csv", "success")
    repeat_check = compare_runs()
    make_conflict_file()
    run_3 = run_dag(3, "orders_conflict.csv", "failed")
    failure_check = compare_after_failure()

    counts = psql("-c", """
        SELECT left(data_version, 12) AS data_version, count(*) AS raw_rows FROM raw.orders GROUP BY 1 ORDER BY 2""")
    layers = psql("-c", """
        SELECT (SELECT count(*) FROM ods.orders) AS ods_orders, (SELECT count(*) FROM dds.orders) AS dds_orders,
               (SELECT count(*) FROM dds.customers) AS dds_customers,
               (SELECT count(*) FROM mart.customer_segments) AS mart_customers""")
    (RESULTS / "layer_counts.txt").write_text(counts + layers)
    (RESULTS / "segment_report.txt").write_text(
        psql("-x", "-v", f"as_of={AS_OF}", "-f", str(SQL / "segment_report.sql")))
    summary = f"""# Сверка контрольных запусков

Файл создан командой `python scripts/control_runs.py`.

## Запуск 1: `{run_1}`

{csv_check}

## Запуск 2: `{run_2}`

{repeat_check}

## Запуск 3: `{run_3}`

{failure_check}
"""
    (RESULTS / "control_runs.md").write_text(summary)
    print(summary)


if __name__ == "__main__":
    main()
