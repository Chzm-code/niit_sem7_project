-- DEV-02: 5 分钟窗口内同机同码故障采样归并；无故障的窗口没有结果行。
SELECT site_id, machine_id, fault_code, win_start, sample_n, first_at, last_at, as_of
FROM dev_fault WHERE site_id = @site_id AND win_start >= @from_ts AND win_start < @to_ts
ORDER BY win_start, machine_id, fault_code;