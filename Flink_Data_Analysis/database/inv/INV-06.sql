-- INV-06：按物料汇总盘点调整（ADJUST）数量的绝对值累计。
SELECT t.site_id, t.sku, s.unit,
       COUNT(*) AS adjust_n,
       SUM(ABS(t.qty_delta)) AS abs_delta
FROM inv_txn t
JOIN cfg_sku s ON s.sku = t.sku
WHERE t.site_id = @site_id AND t.kind = 'ADJUST'
  AND t.event_time >= @from_ts AND t.event_time < @to_ts
GROUP BY t.site_id, t.sku, s.unit
ORDER BY t.sku;
