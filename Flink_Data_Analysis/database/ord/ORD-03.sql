-- 按入队时刻，每半小时到单笔数。
SELECT site_id, TIMESTAMP(DATE(event_time), MAKETIME(HOUR(event_time), FLOOR(MINUTE(event_time)/30)*30, 0)) AS bucket_start,
       COUNT(*) AS orders_n
FROM ord_event WHERE site_id=@site_id AND event_type='QUEUED' AND event_time >= @from_ts AND event_time < @to_ts
GROUP BY site_id, bucket_start ORDER BY bucket_start;
