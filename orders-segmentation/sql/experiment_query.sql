-- Возврат и октябрьская выручка по сегментам одного среза
SELECT segment,
       count(*)                                                                 AS customers,
       round(100.0 * count(*) FILTER (WHERE october_orders > 0) / count(*), 2) AS return_rate_pct,
       round(sum(october_revenue_rub) / count(*), 2)                            AS revenue_per_customer
FROM mart.customer_segments
WHERE as_of = '2026-10-01'
GROUP BY segment
ORDER BY segment
