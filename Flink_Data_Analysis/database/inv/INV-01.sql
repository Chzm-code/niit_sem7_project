-- INV-01：当前站点各物料库存余额；as_of 为最近应用的流水业务时刻。
SELECT b.site_id, b.sku, s.unit, b.qty, s.burst_limit, b.as_of
FROM inv_balance b
JOIN cfg_sku s ON s.sku = b.sku
WHERE b.site_id = @site_id
ORDER BY b.sku;
