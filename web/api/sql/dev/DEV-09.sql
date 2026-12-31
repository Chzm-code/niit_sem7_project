-- DEV-09 待机耗电占比：空闲状态采样电量占全部采样电量百分比。
SELECT @site_id AS site_id,
       ROUND(SUM(CASE WHEN state = 'IDLE' THEN interval_wh ELSE 0 END), 2) AS idle_wh,
       ROUND(SUM(interval_wh), 2) AS total_wh,
       ROUND(100 * SUM(CASE WHEN state = 'IDLE' THEN interval_wh ELSE 0 END)
             / NULLIF(SUM(interval_wh), 0), 2) AS idle_wh_pct
FROM dev_sample
WHERE site_id = @site_id AND sample_time >= @from_ts AND sample_time < @to_ts;