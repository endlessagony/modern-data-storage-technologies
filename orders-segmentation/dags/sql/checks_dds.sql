WITH violation (rule, detail) AS (
    SELECT 'ods_order_id_unique', 'order_id=' || order_id
    FROM ods.orders
    GROUP BY order_id
    HAVING count(*) > 1
    UNION ALL
    SELECT 'ods_matches_raw', format('raw без повторов: %%s, ods: %%s', r.n, o.n)
    FROM (
        SELECT count(DISTINCT (order_id, customer_id, order_date, amount_rub, status)) AS n
        FROM raw.orders
        WHERE data_version = %(data_version)s
    ) r
    CROSS JOIN (SELECT count(*) AS n FROM ods.orders) o
    WHERE r.n <> o.n
    UNION ALL
    SELECT 'dds_order_has_customer', 'order_id=' || o.order_id
    FROM dds.orders o
    LEFT JOIN dds.customers c USING (customer_id)
    WHERE c.customer_id IS NULL
    UNION ALL
    SELECT 'dds_matches_ods', 'order_id=' || coalesce(o.order_id, d.order_id)
    FROM ods.orders o
    FULL JOIN dds.orders d USING (order_id, customer_id, order_date, amount_rub, status)
    WHERE o.order_id IS NULL OR d.order_id IS NULL
)
SELECT rule, count(detail), left(string_agg(detail, '; '), 1000)
FROM unnest(ARRAY[
    'ods_order_id_unique', 'ods_matches_raw', 'dds_order_has_customer', 'dds_matches_ods'
]) AS rule
LEFT JOIN violation USING (rule)
GROUP BY rule
