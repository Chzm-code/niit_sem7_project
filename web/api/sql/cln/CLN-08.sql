-- CLN-08：按返工完工时刻筛选（第 2 轮及以上）；汇总各轮返工 FINISH - CLAIM 作业分钟数。
WITH claims AS (
    SELECT ticket_id, site_id, event_time,
           ROW_NUMBER() OVER (PARTITION BY ticket_id ORDER BY event_time, event_id) AS round_no
    FROM cln_event WHERE site_id = @site_id AND action = 'CLAIM'
), finishes AS (
    SELECT ticket_id, site_id, event_time,
           ROW_NUMBER() OVER (PARTITION BY ticket_id ORDER BY event_time, event_id) AS round_no
    FROM cln_event WHERE site_id = @site_id AND action = 'FINISH'
)
SELECT @site_id AS site_id, COUNT(*) AS rework_rounds_n,
       ROUND(COALESCE(SUM(TIMESTAMPDIFF(MICROSECOND, c.event_time, f.event_time)), 0) / 60000000, 4) AS rework_min
FROM finishes f
JOIN claims c ON c.ticket_id = f.ticket_id AND c.round_no = f.round_no
WHERE f.round_no >= 2 AND f.event_time >= @from_ts AND f.event_time < @to_ts;
