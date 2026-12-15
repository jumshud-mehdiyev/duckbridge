\set ON_ERROR_STOP on
\getenv reader_password DUCKBRIDGE_READER_PASSWORD
BEGIN;
CREATE ROLE duckbridge_reader LOGIN PASSWORD :'reader_password';
REVOKE ALL ON DATABASE duckbridge_synthetic FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE duckbridge_synthetic TO duckbridge_reader;
CREATE SCHEMA synthetic;
GRANT USAGE ON SCHEMA synthetic TO duckbridge_reader;
CREATE TABLE synthetic.customers (id integer PRIMARY KEY, name text NOT NULL);
CREATE TABLE synthetic.products (id integer PRIMARY KEY, name text NOT NULL, price numeric(10,2) NOT NULL);
CREATE TABLE synthetic.orders (
    id integer PRIMARY KEY, customer_id integer NOT NULL REFERENCES synthetic.customers,
    ordered_at timestamptz NOT NULL
);
CREATE TABLE synthetic.order_items (
    order_id integer REFERENCES synthetic.orders, line_no integer,
    product_id integer NOT NULL REFERENCES synthetic.products, quantity integer NOT NULL,
    PRIMARY KEY (order_id, line_no)
);
INSERT INTO synthetic.customers
SELECT id, 'Customer ' || id FROM generate_series(1, 12) AS id;
INSERT INTO synthetic.products
SELECT id, 'Product ' || id, (5 * id + 0.25)::numeric(10,2) FROM generate_series(1, 8) AS id;
INSERT INTO synthetic.orders
SELECT id, 1 + (id - 1) % 12, timestamptz '2025-01-01 00:00:00+00' + id * interval '1 hour'
FROM generate_series(1, 36) AS id;
INSERT INTO synthetic.order_items
SELECT id, line, 1 + (id + line - 2) % 8, 1 + (id * line) % 4
FROM generate_series(1, 36) AS id CROSS JOIN generate_series(1, 3) AS line;
GRANT SELECT ON synthetic.customers, synthetic.products, synthetic.orders,
    synthetic.order_items TO duckbridge_reader;
CREATE SCHEMA duckbridge_source;
CREATE TABLE duckbridge_source.identity (singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), source_id uuid NOT NULL);
INSERT INTO duckbridge_source.identity (source_id) VALUES (gen_random_uuid());
GRANT USAGE ON SCHEMA duckbridge_source TO duckbridge_reader;
GRANT SELECT ON duckbridge_source.identity TO duckbridge_reader;
COMMIT;
