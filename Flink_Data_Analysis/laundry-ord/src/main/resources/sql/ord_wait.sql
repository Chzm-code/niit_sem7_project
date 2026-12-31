-- ORD-02: by STARTED event time, minutes per order in [window_start, window_end).
SELECT site_id, window_start,
       CAST(AVG(CAST(wait_ms AS DECIMAL(20, 4))) / 60000 AS DECIMAL(12, 4)) AS wait_min,
       COUNT(*) AS sample_n, window_end
FROM TABLE(TUMBLE(TABLE order_starts, DESCRIPTOR(rt), INTERVAL '5' MINUTE))
GROUP BY site_id, window_start, window_end
