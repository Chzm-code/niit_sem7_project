"""陈家政的耗材库存分析与流水明细查询。"""
from pathlib import Path

from flask import Blueprint, request

from common import bounds, database, event_rows, load_metrics, metric_result, run_metric, site_id, site_rows

routes = Blueprint("inventory", __name__)
SQL_DIR = Path(__file__).resolve().parent / "sql/inv"
METRICS = load_metrics(
    SQL_DIR, "INV", ("units", "units", "units", "days", "%", "units", "min", "days", "CNY", "receipts")
)
TXN_FIELDS = "txn_id,site_id,sku,kind,event_time,qty_delta,unit_cost"
LIVE_METRICS = {"INV-01", "INV-02"}


def sites():
    return site_rows("inv_txn", "event_time", "txn_id")


def metric(metric_id):
    unit, sql = METRICS[metric_id]
    latest = request.args.get("latest") == "1" and metric_id == "INV-02"
    with database() as cur:
        site = site_id(cur)
        if latest:
            cur.execute(
                """SELECT b.site_id, b.win_start, b.sku, s.unit, b.used_qty, s.burst_limit, b.as_of
                FROM inv_burst b JOIN cfg_sku s ON s.sku = b.sku
                WHERE b.site_id=%s ORDER BY b.win_start DESC, b.sku ASC LIMIT 3""",
                (site,),
            )
            rows = cur.fetchall()
        else:
            start, end = (None, None) if metric_id == "INV-01" else bounds()
            rows = run_metric(cur, sql, site, start, end)

        if metric_id in LIVE_METRICS:
            as_of = max((row["as_of"] for row in rows), default=None)
        else:
            cur.execute("SELECT MAX(event_time) AS t FROM inv_txn WHERE site_id=%s", (site,))
            last_event = cur.fetchone()["t"]
            as_of = last_event if rows else None
        return metric_result(metric_id, unit, rows, as_of)


@routes.get("/api/v1/events/inv")
def events():
    return event_rows(
        "inv_txn",
        TXN_FIELDS,
        "event_time",
        "txn_id",
        ("txn_id", "sku", "kind"),
    )
