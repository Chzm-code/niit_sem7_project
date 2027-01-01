-- DEV-05 停机损失：故障与维修采样的有效覆盖秒数之和 /3600（机器小时），跨日按与自然日的相交区间拆分。
WITH RECURSIVE days(d) AS (
    SELECT DATE(@from_ts)
    UNION ALL
    SELECT d + INTERVAL 1 DAY FROM days WHERE d < DATE(@to_ts)
), ordered AS (
    SELECT site_id, machine_id, sample_id, state, sample_time,
           LEAD(sample_time) OVER (PARTITION BY machine_id ORDER BY sample_time, sample_id) AS next_time
    FROM dev_sample WHERE site_id = @site_id
), intervals AS (
    SELECT sample_time AS s,
           LEAST(sample_time + INTERVAL 30 SECOND,
                 COALESCE(next_time, sample_time + INTERVAL 30 SECOND),
                 CAST(@to_ts AS DATETIME(3))) AS e
    FROM ordered
    WHERE state IN ('FAULT','REPAIR') AND sample_time >= @from_ts AND sample_time < @to_ts
)
SELECT @site_id AS site_id, days.d AS business_day,
       ROUND(SUM(TIMESTAMPDIFF(MICROSECOND,
                   GREATEST(i.s, days.d),
                   LEAST(i.e, days.d + INTERVAL 1 DAY))) / 3600000000.0, 4) AS lost_hours
FROM intervals i
JOIN days ON i.s < days.d + INTERVAL 1 DAY AND i.e > days.d
GROUP BY days.d ORDER BY business_day;