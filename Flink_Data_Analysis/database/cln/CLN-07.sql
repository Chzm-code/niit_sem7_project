-- CLN-07：按首次验收时刻筛选；统计首次 INSPECT 合格率（%），无样本返回 NULL。
WITH first_inspect AS (
    SELECT ticket_id, site_id, inspection, event_time,
           ROW_NUMBER() OVER (PARTITION BY ticket_id ORDER BY event_time, event_id) AS rn
    FROM cln_event WHERE site_id = @site_id AND action = 'INSPECT'
)
SELECT @site_id AS site_id, COUNT(*) AS inspected_n,
       COALESCE(SUM(CASE WHEN inspection = 'PASS' THEN 1 ELSE 0 END), 0) AS pass_n,
       ROUND(100 * SUM(CASE WHEN inspection = 'PASS' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS pass_pct
FROM first_inspect
WHERE rn = 1 AND event_time >= @from_ts AND event_time < @to_ts;
