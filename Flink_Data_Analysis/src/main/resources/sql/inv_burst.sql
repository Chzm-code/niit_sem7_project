-- INV-02: by USE event time, 5-minute tumbling window where total used_qty strictly exceeds burst_limit.
SELECT site_id, sku, window_start,
       SUM(used_qty) AS used_qty,
       window_end
FROM TABLE(TUMBLE(TABLE stock_uses, DESCRIPTOR(rt), INTERVAL '5' MINUTE))
GROUP BY site_id, sku, window_start, window_end
HAVING SUM(used_qty) > MAX(burst_limit)
