-- 取消发生在查询区间；每单取消前平均等待分钟数。
SELECT @site_id AS site_id, COUNT(*) AS sample_n,
       ROUND(AVG(TIMESTAMPDIFF(MICROSECOND,queued_at,event_time))/60000000,4) AS wait_min
FROM ord_event WHERE site_id=@site_id AND event_type='CANCELLED' AND event_time >= @from_ts AND event_time < @to_ts;
