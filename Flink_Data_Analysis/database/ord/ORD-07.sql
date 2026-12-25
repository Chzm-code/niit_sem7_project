-- 按完成时刻筛选；配对开洗可早于查询起点。偶数样本取中间两项均值，单位分钟。
WITH durations AS (
    SELECT c.site_id,c.program,c.order_id,TIMESTAMPDIFF(MICROSECOND,s.event_time,c.event_time) AS elapsed_us
    FROM ord_event c JOIN ord_event s ON s.order_id=c.order_id AND s.event_type='STARTED'
    WHERE c.site_id=@site_id AND c.event_type='COMPLETED' AND c.event_time>=@from_ts AND c.event_time<@to_ts
), ranked AS (
    SELECT site_id,program,elapsed_us,ROW_NUMBER() OVER (PARTITION BY program ORDER BY elapsed_us,order_id) AS rn,
           COUNT(*) OVER (PARTITION BY program) AS sample_n FROM durations
)
SELECT site_id,program,MAX(sample_n) AS sample_n,ROUND(AVG(elapsed_us)/60000000,4) AS median_min
FROM ranked WHERE rn IN ((sample_n+1) DIV 2,(sample_n+2) DIV 2)
GROUP BY site_id,program ORDER BY program;
