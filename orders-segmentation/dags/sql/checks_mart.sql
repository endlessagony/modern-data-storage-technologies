WITH cohort AS (
    SELECT customer_id, sum(amount_rub) AS revenue
    FROM ods.orders
    WHERE status = 'paid'
      AND order_date >= %(history_start)s::date
      AND order_date < %(as_of)s::date
    GROUP BY customer_id
),
violation (rule, detail) AS (
    SELECT 'mart_customer_unique', 'customer_id=' || customer_id
    FROM stg.customer_mart
    GROUP BY customer_id
    HAVING count(*) > 1
    UNION ALL
    SELECT 'mart_matches_cohort', 'customer_id=' || customer_id
    FROM cohort
    FULL JOIN stg.customer_mart m USING (customer_id)
    WHERE cohort.revenue IS NULL OR m.segment IS NULL
    UNION ALL
    SELECT 'mart_monetary_matches_ods', format('витрина: %%s, ods: %%s', m.total, c.total)
    FROM (SELECT sum(monetary_rub) AS total FROM stg.customer_mart) m
    CROSS JOIN (SELECT sum(revenue) AS total FROM cohort) c
    WHERE m.total IS DISTINCT FROM c.total
    UNION ALL
    SELECT 'mart_value_ranges', 'customer_id=' || customer_id
    FROM stg.customer_mart
    WHERE (recency_days BETWEEN 1 AND %(as_of)s::date - %(history_start)s::date
           AND frequency > 0
           AND monetary_rub > 0
           AND october_orders >= 0
           AND (october_orders > 0) = (october_revenue_rub > 0)) IS NOT TRUE
    UNION ALL
    SELECT 'model_exactly_one_selected', 'выбрано моделей: ' || count(*)
    FROM stg.model_results
    WHERE is_selected
    HAVING count(*) <> 1
    UNION ALL
    SELECT 'model_has_k_segments', format('k=%%s, непустых сегментов: %%s', m.k, count(DISTINCT c.segment))
    FROM stg.model_results m
    LEFT JOIN stg.customer_mart c USING (k)
    WHERE m.is_selected
    GROUP BY m.k
    HAVING count(DISTINCT c.segment) <> m.k
    UNION ALL
    SELECT 'model_sizes_match_cohort', format('k=%%s, клиентов в сегментах: %%s', m.k, sum(s.customers))
    FROM stg.model_results m
    LEFT JOIN stg.segment_sizes s USING (k)
    GROUP BY m.k
    HAVING sum(s.customers) IS DISTINCT FROM (SELECT count(*) FROM cohort)
)
SELECT rule, count(detail), left(string_agg(detail, '; '), 1000)
FROM unnest(ARRAY[
    'mart_customer_unique', 'mart_matches_cohort', 'mart_monetary_matches_ods', 'mart_value_ranges',
    'model_exactly_one_selected', 'model_has_k_segments', 'model_sizes_match_cohort'
]) AS rule
LEFT JOIN violation USING (rule)
GROUP BY rule
