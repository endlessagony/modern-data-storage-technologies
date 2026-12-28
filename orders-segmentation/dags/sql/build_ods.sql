TRUNCATE ods.orders;

INSERT INTO ods.orders (order_id, customer_id, order_date, amount_rub, status)
SELECT DISTINCT order_id::bigint, customer_id::bigint, order_date::date, amount_rub::bigint, status
FROM raw.orders
WHERE data_version = %(data_version)s;
