-- 队列 cohort 按入队日归属，跨日取消仍归入原日；百分比。
SELECT q.site_id, DATE(q.event_time) AS business_day, COUNT(*) AS queued_n,
       SUM(EXISTS(SELECT 1 FROM ord_event c WHERE c.order_id=q.order_id AND c.event_type='CANCELLED')) AS cancelled_n,
       ROUND(100*SUM(EXISTS(SELECT 1 FROM ord_event c WHERE c.order_id=q.order_id AND c.event_type='CANCELLED'))
             / NULLIF(COUNT(*),0),2) AS cancel_pct
FROM ord_event q
WHERE q.site_id=@site_id AND q.event_type='QUEUED' AND q.event_time>=@from_ts AND q.event_time<@to_ts
GROUP BY q.site_id, business_day ORDER BY business_day;
