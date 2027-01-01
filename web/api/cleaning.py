"""李宇希的保洁工单分析与明细查询。"""
from pathlib import Path

from flask import Blueprint, request

from common import bounds, database, event_rows, load_metrics, metric_result, run_metric, site_id, site_rows

routes = Blueprint("cleaning", __name__)
SQL_DIR = Path(__file__).resolve().parent / "sql/cln"
METRICS = load_metrics(
    SQL_DIR, "CLN", ("tickets", "tickets", "%", "tickets", "min", "min", "%", "min", "%", "min")
)
EVENT_FIELDS = "event_id,ticket_id,site_id,zone,task_type,source,priority,action,inspection,event_time,due_at"
LIVE_METRICS = {"CLN-01", "CLN-02"}


def sites():
    return site_rows("cln_event", "event_time", "event_id")


def metric(metric_id):
    unit, sql = METRICS[metric_id]
    latest = request.args.get("latest") == "1" and metric_id == "CLN-02"
    with database() as cur:
        site = site_id(cur)
        if latest:
            cur.execute(
                """SELECT site_id, win_start, late_n, as_of FROM cln_late
                WHERE site_id=%s ORDER BY win_start DESC LIMIT 1""",
                (site,),
            )
            rows = cur.fetchall()
        else:
            start, end = (None, None) if metric_id == "CLN-01" else bounds()
            rows = run_metric(cur, sql, site, start, end)

        if metric_id in LIVE_METRICS:
            as_of = max((row["as_of"] for row in rows), default=None)
        else:
            cur.execute("SELECT MAX(event_time) AS t FROM cln_event WHERE site_id=%s", (site,))
            last_event = cur.fetchone()["t"]
            has_observations = bool(rows)
            if has_observations and metric_id == "CLN-05":
                has_observations = rows[0]["sample_n"] > 0
            elif has_observations and metric_id == "CLN-07":
                has_observations = rows[0]["inspected_n"] > 0
            elif has_observations and metric_id == "CLN-08":
                has_observations = rows[0]["rework_rounds_n"] > 0
            as_of = last_event if has_observations else None
        return metric_result(metric_id, unit, rows, as_of)


@routes.get("/api/v1/events/cln")
def events():
    return event_rows(
        "cln_event",
        EVENT_FIELDS,
        "event_time",
        "event_id",
        ("ticket_id", "zone", "task_type", "source", "priority", "action", "inspection"),
        condition="action='FINISH' AND event_time > due_at" if request.args.get("late_only") == "1" else None,
    )
