-- Одна транзакция: читатель видит либо прежнюю публикацию целиком, либо новую.
-- Сегменты и клиенты удаляются каскадом
DELETE FROM mart.model_results WHERE as_of = %(as_of)s::date;

INSERT INTO mart.model_results
    (as_of, k, algorithm, params, sse, silhouette, is_selected, data_version, run_id)
SELECT %(as_of)s::date, k, algorithm, params, sse, silhouette, is_selected, %(data_version)s, %(run_id)s
FROM stg.model_results;

INSERT INTO mart.segment_sizes (as_of, k, segment, customers)
SELECT %(as_of)s::date, k, segment, customers
FROM stg.segment_sizes;

INSERT INTO mart.customer_segments
    (as_of, customer_id, k, segment, recency_days, frequency, monetary_rub,
     october_orders, october_revenue_rub, algorithm, data_version, run_id)
SELECT %(as_of)s::date, c.customer_id, c.k, c.segment, c.recency_days, c.frequency, c.monetary_rub,
       c.october_orders, c.october_revenue_rub, m.algorithm, %(data_version)s, %(run_id)s
FROM stg.customer_mart c
JOIN stg.model_results m ON m.k = c.k AND m.is_selected;
