SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';

CREATE TABLE inventory_events (
  fixture_sequence INT NOT NULL,
  sku STRING NOT NULL,
  event_id STRING NOT NULL,
  event_type STRING NOT NULL,
  quantity_delta INT NOT NULL
) WITH (
  'connector' = 'kafka',
  'topic' = '@INPUT_TOPIC@',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = '@INPUT_TOPIC@-flink',
  'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset',
  'format' = 'json'
);

CREATE TABLE inventory_result (
  sku STRING,
  available_units BIGINT,
  applied_events BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = '@OUTPUT_TOPIC@',
  'properties.bootstrap.servers' = 'kafka:9092',
  'sink.delivery-guarantee' = 'at-least-once',
  'format' = 'json'
);
