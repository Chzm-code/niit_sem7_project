-- 按完成时刻；各程序占该站当期所有完成订单的百分比。
SELECT site_id, program, COUNT(*) AS completed_n, SUM(COUNT(*)) OVER () AS total_n,
       ROUND(100*COUNT(*)/NULLIF(SUM(COUNT(*)) OVER (),0),2) AS program_pct
FROM ord_event WHERE site_id=@site_id AND event_type='COMPLETED' AND event_time >= @from_ts AND event_time < @to_ts
GROUP BY site_id, program ORDER BY program;
