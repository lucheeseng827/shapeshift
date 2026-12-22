-- The shop database, Postgres side. Track 02 pulls it incrementally; track 03 streams its
-- changes through Debezium (wal_level=logical is set by the kit).
CREATE TABLE customers (
  id         integer PRIMARY KEY,
  name       text NOT NULL,
  country    text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE orders (
  id          integer PRIMARY KEY,
  customer_id integer NOT NULL REFERENCES customers (id),
  amount      numeric(10, 2) NOT NULL,
  status      text NOT NULL,
  updated_at  timestamptz NOT NULL
);
INSERT INTO customers (id, name, country, updated_at) VALUES
  (1, 'Ada', 'GB', '2026-07-01T09:00:00Z'),
  (2, 'Grace', 'US', '2026-07-01T09:05:00Z'),
  (3, 'Linus', 'FI', '2026-07-01T09:10:00Z');
INSERT INTO orders (id, customer_id, amount, status, updated_at) VALUES
  (101, 1, 12.50, 'paid', '2026-07-13T09:15:00Z'),
  (102, 2, 3.00, 'pending', '2026-07-13T10:00:00Z'),
  (103, 3, 99.99, 'paid', '2026-07-13T11:30:00Z'),
  (104, 1, 45.00, 'refunded', '2026-07-14T08:00:00Z');
