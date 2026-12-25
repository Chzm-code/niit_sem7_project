-- 仅取 [from,to) 内的 20:00；快照含恰在 20:00 的动作，允许前日订单延续。
WITH RECURSIVE closes(cutoff) AS (
    SELECT TIMESTAMP(DATE(@from_ts),'20:00:00') UNION ALL
    SELECT cutoff + INTERVAL 1 DAY FROM closes WHERE cutoff + INTERVAL 1 DAY < @to_ts
), ranked AS (
    SELECT c.cutoff,e.site_id,e.order_id,e.event_type,e.event_time,
           ROW_NUMBER() OVER (PARTITION BY c.cutoff,e.order_id ORDER BY e.event_time DESC,
               FIELD(e.event_type,'QUEUED','STARTED','COMPLETED','CANCELLED') DESC,e.event_id DESC) AS rn
    FROM closes c JOIN ord_event e ON e.site_id=@site_id AND e.event_time<=c.cutoff
    WHERE c.cutoff>=@from_ts AND c.cutoff<@to_ts
)
SELECT site_id,cutoff,order_id,event_type,event_time FROM ranked
WHERE rn=1 AND event_type IN ('QUEUED','STARTED') ORDER BY cutoff,order_id;
