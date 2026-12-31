-- INV-05：按物料统计报损量占（正常领用量 + 报损量）的百分比（%）；分母为零返回 NULL。
SELECT t.site_id, t.sku, s.unit,
       SUM(CASE WHEN t.kind = 'USE' THEN -t.qty_delta ELSE 0 END) AS used_qty,
       SUM(CASE WHEN t.kind = 'LOSS' THEN -t.qty_delta ELSE 0 END) AS loss_qty,
       ROUND(
           100 * SUM(CASE WHEN t.kind = 'LOSS' THEN -t.qty_delta ELSE 0 END)
           / NULLIF(SUM(CASE WHEN t.kind IN ('USE', 'LOSS') THEN -t.qty_delta ELSE 0 END), 0),
           2
       ) AS loss_pct
FROM inv_txn t
JOIN cfg_sku s ON s.sku = t.sku
WHERE t.site_id = @site_id AND t.kind IN ('USE', 'LOSS')
  AND t.event_time >= @from_ts AND t.event_time < @to_ts
GROUP BY t.site_id, t.sku, s.unit
ORDER BY t.sku;
