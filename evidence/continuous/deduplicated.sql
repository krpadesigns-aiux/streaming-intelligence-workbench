SET 'execution.runtime-mode' = 'streaming';
SET 'table.dml-sync' = 'false';
SET 'table.exec.state.ttl' = '0 ms';

CREATE TABLE inventory_events (
  fixture_sequence INT NOT NULL,
  sku STRING NOT NULL,
  event_id STRING NOT NULL,
  event_type STRING NOT NULL,
  quantity_delta INT NOT NULL,
  event_time STRING NOT NULL,
  processing_time AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'inventory-live-75c3af0eb315-in',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'inventory-live-75c3af0eb315-deduplicated-out-flink',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE inventory_live_75c3af0eb315_deduplicated_out (
  sku STRING,
  available_units BIGINT,
  applied_events BIGINT,
  PRIMARY KEY (sku) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'inventory-live-75c3af0eb315-deduplicated-out',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO inventory_live_75c3af0eb315_deduplicated_out
SELECT sku, SUM(CAST(quantity_delta AS BIGINT)), COUNT(*)
FROM (
  SELECT sku, quantity_delta,
    ROW_NUMBER() OVER (
      PARTITION BY sku, event_id ORDER BY processing_time ASC
    ) AS occurrence
  FROM inventory_events
)
WHERE occurrence = 1
GROUP BY sku;
