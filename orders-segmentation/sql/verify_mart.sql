-- Результат и метрики среза: строка на модель, обе модели видны всегда.
-- Сегменты свёрнуты в JSON, поэтому строки моделей не размножаются.
SELECT m.as_of,
       m.k,
       m.is_selected,
       m.sse,
       m.silhouette,
       s.sizes          AS model_segment_sizes,
       c.customers      AS mart_customers,
       c.sizes          AS mart_segment_sizes,
       m.algorithm,
       left(m.data_version, 12) AS data_version,
       m.run_id
FROM mart.model_results m
CROSS JOIN LATERAL (
    SELECT jsonb_object_agg(segment, customers) AS sizes
    FROM mart.segment_sizes
    WHERE as_of = m.as_of AND k = m.k
) s
CROSS JOIN LATERAL (
    SELECT sum(n) AS customers, jsonb_object_agg(segment, n) AS sizes
    FROM (
        SELECT segment, count(*) AS n
        FROM mart.customer_segments
        WHERE as_of = m.as_of AND k = m.k
        GROUP BY segment
    ) t
) c
WHERE m.as_of = :'as_of'
ORDER BY m.k;
