-- 当前快照；as_of 是已应用的业务时刻。
SELECT site_id, queued_n, as_of FROM ord_queue WHERE site_id = @site_id;
