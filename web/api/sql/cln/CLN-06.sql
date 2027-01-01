-- CLN-06：按各轮完工时刻筛选；配对本轮领取可早于查询起点。按 task_type 统计平均作业分钟数。
WITH claims AS (
    SELECT ticket_id, site_id, event_time,
           ROW_NUMBER() OVER (PARTITION BY ticket_id ORDER BY event_time, event_id) AS round_no
    FROM cln_event WHERE site_id = @site_id AND action = 'CLAIM'
), finishes AS (
    SELECT ticket_id, site_id, task_type, event_time,
           ROW_NUMBER() OVER (PARTITION BY ticket_id ORDER BY event_time, event_id) AS round_no
    FROM cln_event WHERE site_id = @site_id AND action = 'FINISH'
)
SELECT f.site_id, f.task_type, COUNT(*) AS sample_n,
       ROUND(AVG(TIMESTAMPDIFF(MICROSECOND, c.event_time, f.event_time)) / 60000000, 4) AS work_min
FROM finishes f
JOIN claims c ON c.ticket_id = f.ticket_id AND c.round_no = f.round_no
WHERE f.event_time >= @from_ts AND f.event_time < @to_ts
GROUP BY f.site_id, f.task_type ORDER BY f.task_type;
