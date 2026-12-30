-- DEV-01: 最新一分钟空闲快照；每行是一分钟窗口，as_of 为窗口结束时刻。
SELECT site_id, win_start, idle_n, unknown_n, as_of FROM dev_idle
WHERE site_id = @site_id AND win_start >= @from_ts AND win_start < @to_ts ORDER BY win_start;