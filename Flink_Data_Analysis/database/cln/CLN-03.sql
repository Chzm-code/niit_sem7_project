-- CLN-03：按建单时刻；各任务来源占该站当期全部建单的百分比（%）。
SELECT site_id, source, COUNT(*) AS tickets_n, SUM(COUNT(*)) OVER () AS total_n,
       ROUND(100 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS source_pct
FROM cln_event
WHERE site_id = @site_id AND action = 'CREATE' AND event_time >= @from_ts AND event_time < @to_ts
GROUP BY site_id, source ORDER BY source;
