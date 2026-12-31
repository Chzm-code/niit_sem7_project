-- CLN-10：仅取 [@from_ts, @to_ts) 内的 20:00 快照（含恰在 20:00 的动作）；列出尚未合格关闭工单及滞留分钟数。
WITH RECURSIVE closes(cutoff) AS (
    SELECT TIMESTAMP(DATE(@from_ts), '20:00:00') UNION ALL
    SELECT cutoff + INTERVAL 1 DAY FROM closes WHERE cutoff + INTERVAL 1 DAY < @to_ts
), ranked AS (
    SELECT c.cutoff, e.site_id, e.ticket_id, e.action, e.inspection, e.event_time, e.due_at,
           ROW_NUMBER() OVER (PARTITION BY c.cutoff, e.ticket_id ORDER BY e.event_time DESC,
               FIELD(e.action, 'CREATE', 'CLAIM', 'FINISH', 'INSPECT') DESC, e.event_id DESC) AS rn
    FROM closes c JOIN cln_event e ON e.site_id = @site_id AND e.event_time <= c.cutoff
    WHERE c.cutoff >= @from_ts AND c.cutoff < @to_ts
)
SELECT r.site_id, r.cutoff, r.ticket_id, r.action, r.inspection, r.event_time, r.due_at,
       ROUND(TIMESTAMPDIFF(MICROSECOND, cr.event_time, r.cutoff) / 60000000, 4) AS age_min
FROM ranked r
JOIN cln_event cr ON cr.ticket_id = r.ticket_id AND cr.action = 'CREATE'
WHERE r.rn = 1 AND NOT (r.action = 'INSPECT' AND COALESCE(r.inspection, '') = 'PASS')
ORDER BY r.cutoff, r.ticket_id;
