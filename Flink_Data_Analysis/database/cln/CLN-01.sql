-- CLN-01：当前未接单工单数（含待返工）；as_of 是已应用的业务时刻。
SELECT site_id, pending_n, as_of FROM cln_pending WHERE site_id = @site_id;
