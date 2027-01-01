-- INV-03：按业务日和物料汇总正常领用（USE）消耗量（正数）。
SELECT t.site_id, DATE(t.event_time) AS business_day, t.sku, s.unit,
       SUM(-t.qty_delta) AS used_qty
FROM inv_txn t
JOIN cfg_sku s ON s.sku = t.sku
WHERE t.site_id = @site_id AND t.kind = 'USE'
  AND t.event_time >= @from_ts AND t.event_time < @to_ts
GROUP BY t.site_id, business_day, t.sku, s.unit
ORDER BY business_day, t.sku;
