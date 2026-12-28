# SQL-эксперимент

```sql
-- Возврат и октябрьская выручка по сегментам одного среза
SELECT segment,
       count(*)                                                                 AS customers,
       round(100.0 * count(*) FILTER (WHERE october_orders > 0) / count(*), 2) AS return_rate_pct,
       round(sum(october_revenue_rub) / count(*), 2)                            AS revenue_per_customer
FROM mart.customer_segments
WHERE as_of = '2026-10-01'
GROUP BY segment
ORDER BY segment
```

Изменение:

```sql
CREATE INDEX customer_segments_report_idx ON mart.customer_segments (as_of, segment)
INCLUDE (october_orders, october_revenue_rub)
```

| Вариант | Чтение | Блоки | Время трёх выполнений, мс | Медиана, мс |
|---|---|---|---|---|
| без индекса | Seq Scan | 261 | 0.996 / 0.952 / 0.854 | 0.952 |
| покрывающий индекс | Index Only Scan | 27 | 0.993 / 1.002 / 1.012 | 1.002 |

Ответы обоих вариантов совпали:

| segment | customers | return_rate_pct | revenue_per_customer |
|---|---|---|---|
| 0 | 3463 | 35.20 | 1320.91 |
| 1 | 1489 | 68.17 | 3119.26 |
