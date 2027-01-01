"""Database access, serialization and request helpers for the reporting API."""
import base64
import binascii
import json
import os
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pymysql
from flask import jsonify, request

ZONE = timezone(timedelta(hours=8))


class Invalid(ValueError):
    def __init__(self, code, message, status=400):
        self.code, self.message, self.status = code, message, status


@contextmanager
def database():
    conn = pymysql.connect(host=os.environ.get("DB_HOST", "127.0.0.1"),
                           port=int(os.environ.get("DB_PORT", 3306)),
                           user=os.environ.get("DB_USER", "lucky_web"),
                           password=os.environ.get("DB_PASSWORD", ""),
                           database=os.environ.get("DB_NAME", "lucky_laundry"),
                           charset="utf8mb4", cursorclass=pymysql.cursors.DictCursor,
                           connect_timeout=3, read_timeout=15, write_timeout=5)
    try:
        with conn.cursor() as cur:
            yield cur
    finally:
        conn.close()


def wire(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=ZONE).isoformat(timespec="milliseconds")
    if isinstance(value, date):
        return value.isoformat()
    return float(value) if isinstance(value, Decimal) else value


def records(rows):
    return [{key: wire(value) for key, value in row.items()} for row in rows]


def moment(raw):
    try:
        value = datetime.fromisoformat(raw)
        return value.astimezone(ZONE).replace(tzinfo=None) if value.tzinfo else value
    except (ValueError, TypeError, OverflowError):
        raise Invalid("INVALID_RANGE", "时间格式无效，请使用 ISO 日期或日期时间。") from None


def bounds():
    start, end = moment(request.args.get("from")), moment(request.args.get("to"))
    if end <= start:
        raise Invalid("INVALID_RANGE", "结束时间须晚于开始时间。")
    if end - start > timedelta(days=366):
        raise Invalid("INVALID_RANGE", "单次查询最多支持 366 天。")
    return start, end


def site_id(cur):
    site = request.args.get("site_id", "")
    cur.execute("SELECT site_id FROM cfg_site WHERE site_id=%s", (site,))
    if not cur.fetchone():
        raise Invalid("INVALID_SITE", "请选择已配置的站点。")
    return site


def load_metrics(sql_dir, prefix, units):
    ids = (f"{prefix}-{number:02}" for number in range(1, len(units) + 1))
    return {
        metric_id: (unit, (sql_dir / f"{metric_id}.sql").read_text(encoding="utf-8"))
        for metric_id, unit in zip(ids, units, strict=True)
    }


def run_metric(cur, sql, site, start, end):
    cur.execute("SET @site_id=%s,@from_ts=%s,@to_ts=%s", (site, start, end))
    cur.execute(sql)
    return cur.fetchall()


def metric_result(metric_id, unit, rows, as_of):
    return jsonify(id=metric_id, unit=unit, rows=records(rows), as_of=wire(as_of))


def site_rows(table, time_column, key_column):
    with database() as cur:
        cur.execute(f"""SELECT s.site_id, s.site_name,
            (SELECT e.{time_column} FROM {table} e WHERE e.site_id=s.site_id
             ORDER BY e.{time_column} DESC, e.{key_column} DESC LIMIT 1) AS last_event
            FROM cfg_site s ORDER BY s.site_id""")
        return jsonify(rows=records(cur.fetchall()))


def event_rows(table, fields, time_column, key_column, allowed_filters, *, condition=None):
    start, end = bounds()
    try:
        limit = int(request.args.get("limit", "50"))
        if not 1 <= limit <= 200:
            raise ValueError
    except ValueError:
        raise Invalid("INVALID_LIMIT", "每页条数须在 1 至 200 之间。") from None

    with database() as cur:
        site = site_id(cur)
        clauses = ["site_id=%s", f"{time_column}>=%s", f"{time_column}<%s"]
        params = [site, start, end]
        if condition:
            clauses.append(condition)
        for field in allowed_filters:
            value = request.args.get(field)
            if value:
                clauses.append(f"{field}=%s")
                params.append(value)

        token = request.args.get("cursor")
        if token:
            try:
                raw_time, key = json.loads(base64.urlsafe_b64decode(token.encode("ascii")))
                if not isinstance(key, str) or not 1 <= len(key) <= 64:
                    raise ValueError
                time = moment(raw_time)
            except (ValueError, TypeError, UnicodeError, binascii.Error):
                raise Invalid("INVALID_CURSOR", "分页游标无效。") from None
            clauses.append(f"({time_column}>%s OR ({time_column}=%s AND {key_column}>%s))")
            params.extend((time, time, key))

        cur.execute(
            f"SELECT {fields} FROM {table} WHERE " + " AND ".join(clauses)
            + f" ORDER BY {time_column},{key_column} LIMIT %s",
            (*params, limit + 1),
        )
        rows = records(cur.fetchall())
        next_cursor = None
        if len(rows) > limit:
            rows.pop()
            last = rows[-1]
            next_cursor = base64.urlsafe_b64encode(
                json.dumps([last[time_column], last[key_column]]).encode()
            ).decode()
        return jsonify(rows=rows, next_cursor=next_cursor)
