-- The shop database, MySQL side: the same shape as the Postgres seed, so a track can pull from
-- either and compare. Track 03's Debezium connector reads its binlog as `lab` (MySQL 8 writes
-- a row binlog by default), which takes the replication grants.
GRANT RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'lab'@'%';
CREATE TABLE customers (
  id         INT PRIMARY KEY,
  name       VARCHAR(100) NOT NULL,
  country    CHAR(2) NOT NULL,
  updated_at DATETIME(6) NOT NULL
);
CREATE TABLE orders (
  id          INT PRIMARY KEY,
  customer_id INT NOT NULL,
  amount      DECIMAL(10, 2) NOT NULL,
  status      VARCHAR(20) NOT NULL,
  updated_at  DATETIME(6) NOT NULL,
  FOREIGN KEY (customer_id) REFERENCES customers (id)
);
INSERT INTO customers VALUES
  (1, 'Ada', 'GB', '2026-07-01 09:00:00'),
  (2, 'Grace', 'US', '2026-07-01 09:05:00'),
  (3, 'Linus', 'FI', '2026-07-01 09:10:00');
INSERT INTO orders VALUES
  (101, 1, 12.50, 'paid', '2026-07-13 09:15:00'),
  (102, 2, 3.00, 'pending', '2026-07-13 10:00:00'),
  (103, 3, 99.99, 'paid', '2026-07-13 11:30:00'),
  (104, 1, 45.00, 'refunded', '2026-07-14 08:00:00');
