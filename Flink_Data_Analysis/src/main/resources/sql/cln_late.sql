-- CLN-02: by FINISH event time where event_time > due_at, distinct late tickets in [window_start, window_end).
SELECT site_id, window_start,
       COUNT(DISTINCT ticket_id) AS late_n,
       window_end
FROM TABLE(TUMBLE(TABLE late_finishes, DESCRIPTOR(rt), INTERVAL '5' MINUTE))
GROUP BY site_id, window_start, window_end
