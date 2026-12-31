-- INV-10：按物料统计低于标准补货批量（cfg_sku.batch_qty）的到货次数。
SELECT t.site_id, t.sku, s.unit, s.batch_qty,
       COUNT(*) AS receipt_n,
       SUM(CASE WHEN t.qty_delta < s.batch_qty THEN 1 ELSE 0 END) AS small_receipts_n
FROM inv_txn t
JOIN cfg_sku s ON s.sku = t.sku
WHERE t.site_id = @site_id AND t.kind = 'RECEIPT'
  AND t.event_time >= @from_ts AND t.event_time < @to_ts
GROUP BY t.site_id, t.sku, s.unit, s.batch_qty
ORDER BY t.sku;
