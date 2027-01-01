-- DEV-03 运行利用率：每条采样覆盖至下一采样或 30 秒（较短者，且不越过查询右界），运行覆盖秒数占比（%）。
WITH ordered AS (
    SELECT site_id, machine_id, sample_id, state, sample_time,
           LEAD(sample_time) OVER (PARTITION BY machine_id ORDER BY sample_time, sample_id) AS next_time
    FROM dev_sample WHERE site_id = @site_id
), covered AS (
    SELECT state,
           TIMESTAMPDIFF(MICROSECOND, sample_time,
               LEAST(sample_time + INTERVAL 30 SECOND,
                     COALESCE(next_time, sample_time + INTERVAL 30 SECOND),
                     CAST(@to_ts AS DATETIME(3)))) / 1000000.0 AS cover_s
    FROM ordered
    WHERE sample_time >= @from_ts AND sample_time < @to_ts
)
SELECT @site_id AS site_id,
       ROUND(100 * SUM(CASE WHEN state = 'RUN' THEN cover_s ELSE 0 END)
             / NULLIF(SUM(cover_s), 0), 2) AS run_pct
FROM covered;