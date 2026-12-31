-- DEV-08 运行能效：按机型统计运行采样电量（kWh）与运行小时，单位 kWh/运行小时。
WITH ordered AS (
    SELECT site_id, machine_id, sample_id, model, state, interval_wh, sample_time,
           LEAD(sample_time) OVER (PARTITION BY machine_id ORDER BY sample_time, sample_id) AS next_time
    FROM dev_sample WHERE site_id = @site_id
), covered AS (
    SELECT model, state, interval_wh,
           TIMESTAMPDIFF(MICROSECOND, sample_time,
               LEAST(sample_time + INTERVAL 30 SECOND,
                     COALESCE(next_time, sample_time + INTERVAL 30 SECOND),
                     CAST(@to_ts AS DATETIME(3)))) / 1000000.0 AS cover_s
    FROM ordered
    WHERE sample_time >= @from_ts AND sample_time < @to_ts
)
SELECT @site_id AS site_id, model,
       ROUND(SUM(CASE WHEN state = 'RUN' THEN interval_wh ELSE 0 END) / 1000, 4) AS run_kwh,
       ROUND(SUM(CASE WHEN state = 'RUN' THEN cover_s ELSE 0 END) / 3600, 4) AS run_hours,
       ROUND(SUM(CASE WHEN state = 'RUN' THEN interval_wh END) / 1000
             / NULLIF(SUM(CASE WHEN state = 'RUN' THEN cover_s ELSE 0 END) / 3600, 0), 4) AS kwh_per_hour
FROM covered
GROUP BY model ORDER BY model;