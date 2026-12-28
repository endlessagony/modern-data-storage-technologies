-- Профиль и октябрьское поведение сегментов выбранной модели.
-- Название строится из профиля, а не из номера: номера сегментов KMeans произвольны.
WITH segments AS (
    SELECT segment,
           count(*)                                     AS customers,
           avg(recency_days)                            AS avg_r,
           avg(frequency)                               AS avg_f,
           avg(monetary_rub)                            AS avg_m,
           sum(monetary_rub) / sum(frequency)           AS avg_check,
           count(*) FILTER (WHERE october_orders > 0)   AS returned,
           sum(october_revenue_rub)                     AS october_revenue
    FROM mart.customer_segments
    WHERE as_of = :'as_of'
    GROUP BY segment
),
base AS (
    SELECT avg(recency_days) AS r, avg(frequency) AS f
    FROM mart.customer_segments
    WHERE as_of = :'as_of'
)
SELECT segment,
       CASE WHEN avg_r <= r THEN 'недавние' ELSE 'давно не покупали' END
           || ', ' || CASE WHEN avg_f >= f THEN 'частые' ELSE 'редкие' END AS name,
       customers,
       round(100.0 * customers / sum(customers) OVER (), 2) AS customers_pct,
       round(avg_r, 2)                                      AS avg_r_days,
       round(avg_f, 2)                                      AS avg_f_orders,
       round(avg_m, 2)                                      AS avg_m_rub,
       round(avg_check, 2)                                  AS avg_check_rub,
       returned,
       round(100.0 * returned / customers, 2)               AS return_rate_pct,
       october_revenue                                      AS october_revenue_rub,
       round(october_revenue / customers, 2)                AS october_revenue_per_customer_rub
FROM segments
CROSS JOIN base
ORDER BY avg_m DESC;
