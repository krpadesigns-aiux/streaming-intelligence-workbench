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
  'topic' = 'inventory-dd3b3qlb-faulty-in',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'inventory-dd3b3qlb-faulty-in-flink',
  'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset',
  'format' = 'json'
);

CREATE TABLE inventory_dd3b3qlb_faulty_out (
  sku STRING,
  available_units BIGINT,
  applied_events BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'inventory-dd3b3qlb-faulty-out',
  'properties.bootstrap.servers' = 'kafka:9092',
  'sink.delivery-guarantee' = 'at-least-once',
  'format' = 'json'
);
INSERT INTO inventory_dd3b3qlb_faulty_out
SELECT sku, SUM(CAST(quantity_delta AS BIGINT)), COUNT(*)
FROM inventory_events
GROUP BY sku;
