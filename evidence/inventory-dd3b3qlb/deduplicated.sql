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
  'topic' = 'inventory-dd3b3qlb-deduplicated-in',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'inventory-dd3b3qlb-deduplicated-in-flink',
  'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset',
  'format' = 'json'
);

CREATE TABLE inventory_dd3b3qlb_deduplicated_out (
  sku STRING,
  available_units BIGINT,
  applied_events BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'inventory-dd3b3qlb-deduplicated-out',
  'properties.bootstrap.servers' = 'kafka:9092',
  'sink.delivery-guarantee' = 'at-least-once',
  'format' = 'json'
);
INSERT INTO inventory_dd3b3qlb_deduplicated_out
SELECT sku, SUM(CAST(quantity_delta AS BIGINT)), COUNT(*)
FROM (
  SELECT sku, quantity_delta,
    ROW_NUMBER() OVER (
      PARTITION BY sku, event_id ORDER BY fixture_sequence ASC
    ) AS occurrence
  FROM inventory_events
)
WHERE occurrence = 1
GROUP BY sku;
