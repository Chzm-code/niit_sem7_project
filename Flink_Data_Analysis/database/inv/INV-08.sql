-- INV-08：期末余额 / 截止日前 7 个完整日平均领用量（含零领用日）；历史不足 7 日或零分母返回 NULL。
WITH bounds AS (
    SELECT TIMESTAMP(DATE(@to_ts)) AS end_bound,
           TIMESTAMP(DATE(@to_ts)) - INTERVAL 7 DAY AS win_start
), stats AS (
    SELECT t.site_id, t.sku,
           MIN(DATE(t.event_time)) AS first_day,
           SUM(t.qty_delta) AS ending_qty,
           SUM(CASE WHEN t.kind = 'USE' AND t.event_time >= b.win_start AND t.event_time < b.end_bound
                    THEN -t.qty_delta ELSE 0 END) AS use_7d
    FROM inv_txn t
    CROSS JOIN bounds b
    WHERE t.site_id = @site_id AND t.event_time < @to_ts
    GROUP BY t.site_id, t.sku
)
SELECT st.site_id, st.sku, s.unit, st.ending_qty,
       ROUND(st.use_7d / 7, 4) AS avg_daily_use,
       CASE
           WHEN st.first_day > DATE(b.win_start) OR st.use_7d = 0 THEN NULL
           ELSE ROUND(st.ending_qty / (st.use_7d / 7), 4)
       END AS cover_days
FROM stats st
CROSS JOIN bounds b
JOIN cfg_sku s ON s.sku = st.sku
ORDER BY st.sku;
