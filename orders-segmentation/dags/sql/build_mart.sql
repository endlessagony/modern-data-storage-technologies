-- Октябрь присоединяется после обучения: в задачу Spark он не попадает
TRUNCATE stg.customer_mart;

INSERT INTO stg.customer_mart
SELECT s.*, coalesce(o.orders, 0), coalesce(o.revenue, 0)
FROM stg.customer_segments s
LEFT JOIN (
    SELECT customer_id, count(*) AS orders, sum(amount_rub) AS revenue
    FROM dds.orders
    WHERE status = 'paid'
      AND order_date >= %(as_of)s::date
      AND order_date < %(outcome_end)s::date
    GROUP BY customer_id
) o USING (customer_id);
