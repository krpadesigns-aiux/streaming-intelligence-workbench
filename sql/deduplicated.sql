INSERT INTO inventory_result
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
