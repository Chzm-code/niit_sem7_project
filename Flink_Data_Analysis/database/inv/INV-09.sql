-- INV-09：按物料核算正常领用（USE）标准成本（元，保留两位小数）。
SELECT t.site_id, t.sku, s.unit,
       SUM(-t.qty_delta) AS used_qty,
       ROUND(SUM((-t.qty_delta) * t.unit_cost), 2) AS cost
FROM inv_txn t
JOIN cfg_sku s ON s.sku = t.sku
WHERE t.site_id = @site_id AND t.kind = 'USE'
  AND t.event_time >= @from_ts AND t.event_time < @to_ts
GROUP BY t.site_id, t.sku, s.unit
ORDER BY t.sku;
