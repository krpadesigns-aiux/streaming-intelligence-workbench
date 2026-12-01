INSERT INTO inventory_result
SELECT sku, SUM(CAST(quantity_delta AS BIGINT)), COUNT(*)
FROM inventory_events
GROUP BY sku;
