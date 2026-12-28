"""Один запрос к витрине до и после покрывающего индекса: план, три замера, медиана."""

import re
from pathlib import Path
from statistics import median

import psycopg2

HOME = Path("/opt/airflow")
QUERY = (HOME / "sql" / "experiment_query.sql").read_text()
OUT = HOME / "results" / "sql_experiment"
INDEX = """CREATE INDEX customer_segments_report_idx ON mart.customer_segments (as_of, segment)
INCLUDE (october_orders, october_revenue_rub)"""

OUT.mkdir(exist_ok=True)
conn = psycopg2.connect("")
# VACUUM не работает внутри транзакции
conn.autocommit = True
cur = conn.cursor()


def measure(variant: str) -> tuple:
    # Карта видимости нужна для Index Only Scan, статистика нужна планировщику
    cur.execute("VACUUM ANALYZE mart.customer_segments")
    plans, times = [], []
    for attempt in range(4):
        cur.execute("EXPLAIN (ANALYZE, BUFFERS) " + QUERY)
        plan = "\n".join(line for (line,) in cur.fetchall())
        # Попытка 0 прогревает кэш и в замеры не входит
        if attempt:
            plans.append(plan)
            times.append(float(re.search(r"Execution Time: ([\d.]+)", plan)[1]))
    (OUT / f"plan_{variant}.txt").write_text("\n\n".join(plans) + "\n")
    cur.execute(QUERY)
    scan = re.search(r"(Seq Scan|Index Only Scan|Bitmap Heap Scan|Index Scan)", plans[-1])[1]
    blocks = re.search(r"Buffers: shared hit=(\d+)", plans[-1])[1]
    return scan, blocks, times, median(times), cur.fetchall()


try:
    before = measure("1_baseline")
    cur.execute(INDEX)
    after = measure("2_covering_index")
finally:
    cur.execute("DROP INDEX IF EXISTS mart.customer_segments_report_idx")

assert before[4] == after[4], "ответ изменился"
rows = [
    f"| {name} | {scan} | {blocks} | {' / '.join(f'{t:.3f}' for t in times)} | {med:.3f} |"
    for name, (scan, blocks, times, med, _) in (("без индекса", before), ("покрывающий индекс", after))
]
answer = "\n".join("| " + " | ".join(map(str, row)) + " |" for row in after[4])
summary = f"""# SQL-эксперимент

```sql
{QUERY.strip()}
```

Изменение:

```sql
{INDEX}
```

| Вариант | Чтение | Блоки | Время трёх выполнений, мс | Медиана, мс |
|---|---|---|---|---|
{chr(10).join(rows)}

Ответы обоих вариантов совпали:

| segment | customers | return_rate_pct | revenue_per_customer |
|---|---|---|---|
{answer}
"""
(OUT / "summary.md").write_text(summary)
print(summary)
