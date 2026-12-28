TRUNCATE dds.orders, dds.customers;

INSERT INTO dds.customers (customer_id)
SELECT DISTINCT customer_id FROM ods.orders;

INSERT INTO dds.orders (order_id, customer_id, order_date, amount_rub, status)
SELECT order_id, customer_id, order_date, amount_rub, status FROM ods.orders;
