INSERT INTO @SINK_TABLE@
SELECT sku, SUM(CAST(quantity_delta AS BIGINT)), COUNT(*)
FROM inventory_events
GROUP BY sku;
