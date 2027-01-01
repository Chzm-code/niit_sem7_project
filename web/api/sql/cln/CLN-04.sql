-- CLN-04：按建单时刻统计各区域工单数（张），返工不增加建单数；降序排列，平局按区域码升序。
SELECT site_id, zone, COUNT(*) AS tickets_n
FROM cln_event
WHERE site_id = @site_id AND action = 'CREATE' AND event_time >= @from_ts AND event_time < @to_ts
GROUP BY site_id, zone ORDER BY tickets_n DESC, zone ASC;
