-- Выполняется один раз, при создании тома PostgreSQL
CREATE DATABASE airflow;

CREATE SCHEMA raw;
CREATE SCHEMA ods;
CREATE SCHEMA dds;
CREATE SCHEMA stg;
CREATE SCHEMA dq;
CREATE SCHEMA mart;

-- Raw: строка файла как есть. data_version = SHA-256 содержимого файла
CREATE TABLE raw.orders (
    data_version text NOT NULL,
    file_line    int  NOT NULL,
    order_id     text,
    customer_id  text,
    order_date   text,
    amount_rub   text,
    status       text,
    PRIMARY KEY (data_version, file_line)
);

-- ODS: один заказ, точные повторы удалены
CREATE TABLE ods.orders (
    order_id    bigint PRIMARY KEY CHECK (order_id > 0),
    customer_id bigint NOT NULL CHECK (customer_id > 0),
    order_date  date   NOT NULL,
    amount_rub  bigint NOT NULL CHECK (amount_rub > 0),
    status      text   NOT NULL CHECK (status IN ('paid', 'cancelled'))
);

-- DDS: покупатель и его заказы
CREATE TABLE dds.customers (
    customer_id bigint PRIMARY KEY
);

CREATE TABLE dds.orders (
    order_id    bigint PRIMARY KEY,
    customer_id bigint NOT NULL REFERENCES dds.customers,
    order_date  date   NOT NULL,
    amount_rub  bigint NOT NULL,
    status      text   NOT NULL
);

-- STG: результат текущего запуска до проверок. Ключей нет намеренно:
-- дубль должен дойти до проверки и попасть в счётчик нарушений
CREATE TABLE stg.customer_segments (
    customer_id    bigint,
    k              int,
    segment        int,
    recency_days   int,
    frequency      bigint,
    monetary_rub   bigint
);

CREATE TABLE stg.customer_mart (
    LIKE stg.customer_segments,
    october_orders      bigint,
    october_revenue_rub bigint
);

CREATE TABLE stg.model_results (
    k           int,
    algorithm   text,
    params      jsonb,
    sse         double precision,
    silhouette  double precision,
    is_selected boolean
);

CREATE TABLE stg.segment_sizes (
    k         int,
    segment   int,
    customers bigint
);

-- DQ: число нарушений по каждому правилу каждого запуска
CREATE TABLE dq.check_results (
    run_id     text        NOT NULL,
    rule       text        NOT NULL,
    violations bigint      NOT NULL,
    details    text,
    checked_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, rule)
);

-- MART: последняя корректная публикация для каждой даты среза
CREATE TABLE mart.model_results (
    as_of        date             NOT NULL,
    k            int              NOT NULL,
    algorithm    text             NOT NULL,
    params       jsonb            NOT NULL,
    sse          double precision NOT NULL,
    silhouette   double precision NOT NULL,
    is_selected  boolean          NOT NULL,
    data_version text             NOT NULL,
    run_id       text             NOT NULL,
    published_at timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (as_of, k)
);

CREATE TABLE mart.segment_sizes (
    as_of     date   NOT NULL,
    k         int    NOT NULL,
    segment   int    NOT NULL,
    customers bigint NOT NULL CHECK (customers > 0),
    PRIMARY KEY (as_of, k, segment),
    FOREIGN KEY (as_of, k) REFERENCES mart.model_results ON DELETE CASCADE
);

CREATE TABLE mart.customer_segments (
    as_of               date        NOT NULL,
    customer_id         bigint      NOT NULL,
    k                   int         NOT NULL,
    segment             int         NOT NULL,
    recency_days        int         NOT NULL,
    frequency           bigint      NOT NULL,
    monetary_rub        bigint      NOT NULL,
    october_orders      bigint      NOT NULL,
    october_revenue_rub bigint      NOT NULL,
    algorithm           text        NOT NULL,
    data_version        text        NOT NULL,
    run_id              text        NOT NULL,
    published_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (as_of, customer_id),
    FOREIGN KEY (as_of, k, segment) REFERENCES mart.segment_sizes ON DELETE CASCADE
);
