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
  'topic' = '@INPUT_TOPIC@',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = '@OUTPUT_TOPIC@-flink',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE @SINK_TABLE@ (
  sku STRING,
  available_units BIGINT,
  applied_events BIGINT,
  PRIMARY KEY (sku) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = '@OUTPUT_TOPIC@',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);
