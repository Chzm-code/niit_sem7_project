-- DEV-02: FAULT samples grouped by site, machine, fault code and 5-minute event-time window.
SELECT site_id, machine_id, fault_code, window_start AS win_start,
       COUNT(*) AS sample_n, MIN(sample_time) AS first_at, MAX(sample_time) AS last_at,
       window_end AS as_of
FROM TABLE(TUMBLE(TABLE fault_samples, DESCRIPTOR(rt), INTERVAL '5' MINUTE))
GROUP BY site_id, machine_id, fault_code, window_start, window_end