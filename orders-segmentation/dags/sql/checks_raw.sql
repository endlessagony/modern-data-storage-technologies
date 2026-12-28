-- Возвращает (rule, violations, details): по строке на правило, даже если нарушений нет
WITH src AS (
    SELECT * FROM raw.orders WHERE data_version = %(data_version)s
),
conflict AS (
    SELECT order_id
    FROM src
    GROUP BY order_id
    HAVING count(DISTINCT (customer_id, order_date, amount_rub, status)) > 1
),
violation (rule, detail) AS (
    SELECT 'raw_required_fields', 'строка ' || file_line
    FROM src
    WHERE '' IN (trim(order_id), trim(customer_id), trim(order_date), trim(amount_rub), trim(status))
    UNION ALL
    -- До 18 цифр: такое число точно помещается в bigint
    SELECT 'raw_positive_integers', 'строка ' || file_line
    FROM src
    WHERE EXISTS (
        SELECT FROM unnest(ARRAY[order_id, customer_id, amount_rub]) AS v
        WHERE trim(v) <> '' AND v !~ '^[1-9][0-9]{0,17}$'
    )
    UNION ALL
    SELECT 'raw_date_range', 'строка ' || file_line || ': ' || order_date
    FROM src
    WHERE trim(order_date) <> ''
      AND CASE
              WHEN order_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' AND pg_input_is_valid(order_date, 'date')
              THEN order_date::date NOT BETWEEN %(export_start)s::date AND %(export_end)s::date
              ELSE true
          END
    UNION ALL
    SELECT 'raw_status', 'строка ' || file_line || ': ' || status
    FROM src
    WHERE trim(status) <> '' AND status NOT IN ('paid', 'cancelled')
    UNION ALL
    SELECT 'raw_order_conflict',
           'order_id=' || order_id || ': ' || string_agg(
               format('строка %%s (%%s, %%s, %%s, %%s)', file_line, customer_id, order_date, amount_rub, status),
               ' / ' ORDER BY file_line)
    FROM src
    JOIN conflict USING (order_id)
    GROUP BY order_id
    UNION ALL
    -- Без этого правила другой as_of молча дал бы неполные окна
    SELECT 'raw_window_covered', 'окна среза выходят за границы выгрузки'
    WHERE %(history_start)s::date < %(export_start)s::date
       OR %(outcome_end)s::date > %(export_end)s::date + 1
)
SELECT rule, count(detail), left(string_agg(detail, '; '), 1000)
FROM unnest(ARRAY[
    'raw_required_fields', 'raw_positive_integers', 'raw_date_range',
    'raw_status', 'raw_order_conflict', 'raw_window_covered'
]) AS rule
LEFT JOIN violation USING (rule)
GROUP BY rule
