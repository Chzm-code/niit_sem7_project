-- INV-04：按到货时刻筛选（前一次到货可早于查询起点）；按物料计算相邻到货间隔平均天数。
WITH receipts AS (
    SELECT site_id, sku, event_time,
           LAG(event_time) OVER (PARTITION BY site_id, sku ORDER BY event_time, txn_id) AS prev_time
    FROM inv_txn
    WHERE site_id = @site_id AND kind = 'RECEIPT'
)
SELECT r.site_id, r.sku, s.unit, COUNT(*) AS gap_n,
       ROUND(AVG(TIMESTAMPDIFF(MICROSECOND, r.prev_time, r.event_time)) / 86400000000, 4) AS gap_days
FROM receipts r
JOIN cfg_sku s ON s.sku = r.sku
WHERE r.prev_time IS NOT NULL AND r.event_time >= @from_ts AND r.event_time < @to_ts
GROUP BY r.site_id, r.sku, s.unit
ORDER BY r.sku;
