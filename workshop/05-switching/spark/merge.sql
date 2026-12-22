-- One day's orders (JSON Lines, ${src}) merged into ${table} on `id`. The schema is
-- written out, so a field the day adds (day 2's `coupon`) is dropped rather than failing the
-- MERGE: Spark does not say it was there.
CREATE TABLE IF NOT EXISTS ${table} (
  id BIGINT, customer STRING, amount DOUBLE, status STRING, updated_at TIMESTAMP
) USING iceberg;

CREATE OR REPLACE TEMPORARY VIEW day
  (id BIGINT, customer STRING, amount DOUBLE, status STRING, updated_at TIMESTAMP)
  USING json OPTIONS (path '${src}');

MERGE INTO ${table} t USING day s ON t.id = s.id
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *;
