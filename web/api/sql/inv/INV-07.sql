-- INV-07：按期初与流水累计余额，统计余额归零至下次转正与查询区间的相交缺货分钟数；未补货计至查询截止并标记 unrecovered。
WITH ledger AS (
    SELECT site_id, sku, event_time, txn_id,
           SUM(qty_delta) OVER (PARTITION BY sku ORDER BY event_time, txn_id) AS bal,
           LEAD(event_time) OVER (PARTITION BY sku ORDER BY event_time, txn_id) AS next_time
    FROM inv_txn
    WHERE site_id = @site_id AND event_time < @to_ts
), spans AS (
    SELECT site_id, sku,
           GREATEST(event_time, @from_ts) AS seg_start,
           LEAST(COALESCE(next_time, @to_ts), @to_ts) AS seg_end,
           CASE WHEN next_time IS NULL OR next_time >= @to_ts THEN 1 ELSE 0 END AS is_unrecovered
    FROM ledger
    WHERE bal = 0
)
SELECT sp.site_id, sp.sku, s.unit,
       COUNT(*) AS stockout_n,
       ROUND(SUM(TIMESTAMPDIFF(MICROSECOND, sp.seg_start, sp.seg_end)) / 60000000, 4) AS stockout_min,
       MAX(sp.is_unrecovered) AS unrecovered
FROM spans sp
JOIN cfg_sku s ON s.sku = sp.sku
WHERE sp.seg_end > sp.seg_start
GROUP BY sp.site_id, sp.sku, s.unit
ORDER BY sp.sku;
