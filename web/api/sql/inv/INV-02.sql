-- INV-02：5 分钟已关闭窗口内同站同物料领用量严格超过 burst_limit 的提醒。
SELECT b.site_id, b.win_start, b.sku, s.unit, b.used_qty, s.burst_limit, b.as_of
FROM inv_burst b
JOIN cfg_sku s ON s.sku = b.sku
WHERE b.site_id = @site_id AND b.win_start >= @from_ts AND b.win_start < @to_ts
ORDER BY b.win_start, b.sku;
