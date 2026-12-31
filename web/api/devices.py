"""邱逸飞的设备分析与采样明细查询。"""
from pathlib import Path

from flask import Blueprint, request

from common import bounds, database, event_rows, load_metrics, metric_result, run_metric, site_id, site_rows

routes = Blueprint("devices", __name__)
SQL_DIR = Path(__file__).resolve().parent / "sql/dev"
METRICS = load_metrics(
    SQL_DIR, "DEV", ("machines", "alerts", "%", "faults", "machine-hours", "min", "%", "kWh/run-hour", "%", "%")
)
SAMPLE_FIELDS = "sample_id,machine_id,site_id,model,state,fault_code,sample_time,interval_wh"
WINDOW_METRICS = {"DEV-01", "DEV-02"}


def sites():
    return site_rows("dev_sample", "sample_time", "sample_id")


def metric(metric_id):
    unit, sql = METRICS[metric_id]
    latest = request.args.get("latest") == "1" and metric_id == "DEV-01"
    with database() as cur:
        site = site_id(cur)
        if latest:
            cur.execute("""SELECT site_id,win_start,idle_n,unknown_n,as_of FROM dev_idle
                WHERE site_id=%s ORDER BY win_start DESC LIMIT 1""", (site,))
            rows = cur.fetchall()
        else:
            rows = run_metric(cur, sql, site, *bounds())

        if metric_id in WINDOW_METRICS:
            as_of = max((row["as_of"] for row in rows), default=None)
        else:
            cur.execute("SELECT MAX(sample_time) AS t FROM dev_sample WHERE site_id=%s", (site,))
            as_of = cur.fetchone()["t"] if rows else None
        return metric_result(metric_id, unit, rows, as_of)


@routes.get("/api/v1/events/dev")
def events():
    return event_rows(
        "dev_sample", SAMPLE_FIELDS, "sample_time", "sample_id",
        ("machine_id", "model", "state", "fault_code"),
    )
