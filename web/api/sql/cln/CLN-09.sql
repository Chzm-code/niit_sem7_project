-- CLN-09：按建单业务日；高优先级工单占当日全部建单的百分比（%）。
SELECT site_id, DATE(event_time) AS business_day, COUNT(*) AS total_n,
       SUM(CASE WHEN priority = 'HIGH' THEN 1 ELSE 0 END) AS high_n,
       ROUND(100 * SUM(CASE WHEN priority = 'HIGH' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS high_pct
FROM cln_event
WHERE site_id = @site_id AND action = 'CREATE' AND event_time >= @from_ts AND event_time < @to_ts
GROUP BY site_id, business_day ORDER BY business_day;
