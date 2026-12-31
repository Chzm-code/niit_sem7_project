"""陈政铭的订单分析与明细查询。"""
from pathlib import Path

from flask import Blueprint, request

from common import bounds, database, event_rows, load_metrics, metric_result, run_metric, site_id, site_rows

routes = Blueprint("orders", __name__)
SQL_DIR = Path(__file__).resolve().parents[2] / "Flink_Data_Analysis/database/ord"
METRICS = load_metrics(
    SQL_DIR, "ORD", ("orders", "min", "orders", "%", "min", "%", "min", "CNY", "orders", "orders/machine")
)
EVENT_FIELDS = "event_id,order_id,site_id,machine_id,event_type,event_time,queued_at,program,paid_amount"


def sites():
    return site_rows("ord_event", "event_time", "event_id")


def metric(metric_id):
    unit, sql = METRICS[metric_id]
    latest = request.args.get("latest") == "1" and metric_id == "ORD-02"
    with database() as cur:
        site = site_id(cur)
        if latest:
            cur.execute("""SELECT site_id,win_start,wait_min,sample_n,as_of FROM ord_wait
                WHERE site_id=%s ORDER BY win_start DESC LIMIT 1""", (site,))
            rows = cur.fetchall()
        else:
            start, end = (None, None) if metric_id == "ORD-01" else bounds()
            rows = run_metric(cur, sql, site, start, end)

        if metric_id in ("ORD-01", "ORD-02"):
            as_of = max((row["as_of"] for row in rows), default=None)
        else:
            cur.execute("SELECT MAX(event_time) AS t FROM ord_event WHERE site_id=%s", (site,))
            last_event = cur.fetchone()["t"]
            has_observations = rows and (metric_id != "ORD-05" or rows[0]["sample_n"] > 0)
            as_of = last_event if has_observations else None
        return metric_result(metric_id, unit, rows, as_of)


@routes.get("/api/v1/events/ord")
def events():
    return event_rows(
        "ord_event", EVENT_FIELDS, "event_time", "event_id",
        ("order_id", "machine_id", "program", "event_type"),
    )
