-- 按完成日确认实收，单位元。
SELECT site_id,DATE(event_time) AS business_day,COUNT(*) AS completed_n,SUM(paid_amount) AS revenue
FROM ord_event WHERE site_id=@site_id AND event_type='COMPLETED' AND event_time >= @from_ts AND event_time < @to_ts
GROUP BY site_id,business_day ORDER BY business_day;
