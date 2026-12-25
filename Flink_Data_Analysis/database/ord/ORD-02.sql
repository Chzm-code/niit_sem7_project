-- 5 分钟已关闭窗口；单位分钟，无样本的窗口没有结果行。
SELECT site_id, win_start, wait_min, sample_n, as_of FROM ord_wait
WHERE site_id = @site_id AND win_start >= @from_ts AND win_start < @to_ts ORDER BY win_start;
