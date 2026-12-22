-- The `events` topic into lake.flink.events, continuously. Iceberg's Flink sink commits on each
-- checkpoint, so the checkpoint interval is how stale the table may be.
SET 'execution.checkpointing.interval' = '10s';
SET 'pipeline.name' = 'events-to-iceberg';

CREATE TEMPORARY TABLE events_topic (
  id STRING,
  `user` STRING,
  page STRING,
  `at` TIMESTAMP_LTZ(3),
  kafka_partition INT METADATA FROM 'partition' VIRTUAL,
  kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
) WITH (
  'connector' = 'kafka',
  'topic' = 'events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-events',
  -- From the earliest record, into a table this job alone fills. Its progress lives in its
  -- checkpoints, which a session cluster without high availability loses on a restart: drop the
  -- table before submitting the job again (the README says how), and the topic is replayed into
  -- it whole, nothing missing and nothing twice.
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TABLE IF NOT EXISTS lake.flink.events (
  id STRING, `user` STRING, page STRING, `at` TIMESTAMP_LTZ(6),
  kafka_partition BIGINT, kafka_offset BIGINT
);

INSERT INTO lake.flink.events
SELECT id, `user`, page, `at`, kafka_partition, kafka_offset FROM events_topic;
