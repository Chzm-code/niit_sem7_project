-- 含零单日。显示选中站每天每台机器的订单数，以及固定方向 S01 − S02 的差。
WITH RECURSIVE days(d) AS (
    SELECT DATE(@from_ts) UNION ALL SELECT d + INTERVAL 1 DAY FROM days WHERE d + INTERVAL 1 DAY < @to_ts
), machines AS (
    SELECT site_id,COUNT(*) AS machine_n FROM cfg_machine GROUP BY site_id
), arrivals AS (
    SELECT site_id,DATE(event_time) AS d,COUNT(*) AS orders_n FROM ord_event
    WHERE event_type='QUEUED' AND event_time >= @from_ts AND event_time < @to_ts GROUP BY site_id,d
), loads AS (
    SELECT days.d,s.site_id,COALESCE(a.orders_n,0) AS orders_n,COALESCE(m.machine_n,0) AS machine_n,
           COALESCE(a.orders_n,0)/NULLIF(m.machine_n,0) AS per_machine
    FROM days CROSS JOIN cfg_site s LEFT JOIN machines m ON m.site_id=s.site_id
    LEFT JOIN arrivals a ON a.site_id=s.site_id AND a.d=days.d
), compared AS (
    SELECT loads.*,MAX(CASE WHEN site_id='S01' THEN per_machine END) OVER (PARTITION BY d)
                 - MAX(CASE WHEN site_id='S02' THEN per_machine END) OVER (PARTITION BY d) AS gap FROM loads
)
SELECT d AS business_day,site_id,orders_n,machine_n,per_machine,gap FROM compared
WHERE site_id=@site_id ORDER BY business_day;
