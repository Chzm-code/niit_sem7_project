-- CLN-05：按首次领取时刻筛选；配对建单可早于查询起点。统计首次 CLAIM - CREATE 平均分钟数。
WITH first_claim AS (
    SELECT ticket_id, site_id, event_time,
           ROW_NUMBER() OVER (PARTITION BY ticket_id ORDER BY event_time, event_id) AS rn
    FROM cln_event WHERE site_id = @site_id AND action = 'CLAIM'
)
SELECT @site_id AS site_id, COUNT(*) AS sample_n,
       ROUND(AVG(TIMESTAMPDIFF(MICROSECOND, cr.event_time, fc.event_time)) / 60000000, 4) AS claim_min
FROM first_claim fc
JOIN cln_event cr ON cr.ticket_id = fc.ticket_id AND cr.action = 'CREATE'
WHERE fc.rn = 1 AND fc.event_time >= @from_ts AND fc.event_time < @to_ts;
