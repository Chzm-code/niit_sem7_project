-- CLN-02：5 分钟已关闭窗口内超时完工的去重工单数；无超时窗口没有结果行。
SELECT site_id, win_start, late_n, as_of FROM cln_late
WHERE site_id = @site_id AND win_start >= @from_ts AND win_start < @to_ts
ORDER BY win_start;
