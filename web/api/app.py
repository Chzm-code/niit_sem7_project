"""LuckyCode reporting API. Run behind the same-origin Nginx virtual host."""
import pymysql
from flask import Flask, jsonify, request

import cleaning
import devices
import inventory
import orders
from common import Invalid, database

app = Flask(__name__)
app.json.ensure_ascii = False
app.register_blueprint(orders.routes)
app.register_blueprint(devices.routes)
app.register_blueprint(cleaning.routes)
app.register_blueprint(inventory.routes)
DOMAINS = {"ord": orders, "dev": devices, "cln": cleaning, "inv": inventory}


@app.errorhandler(Invalid)
def invalid(error):
    return jsonify(error={"code": error.code, "message": error.message}), error.status


@app.errorhandler(pymysql.MySQLError)
def unavailable(error):
    app.logger.warning("Reporting query failed (MySQL code %s)", error.args[0] if error.args else "-")
    return jsonify(error={"code": "DB_UNAVAILABLE", "message": "报表数据库暂不可用，请稍后重试。"}), 503


@app.after_request
def no_cache(response):
    response.headers["Cache-Control"] = "no-store"
    return response


@app.get("/api/v1/sites")
def sites():
    domain = DOMAINS.get(request.args.get("domain", "ord"))
    if domain is None:
        raise Invalid("UNKNOWN_DOMAIN", "报表模块不存在。", 404)
    return domain.sites()


@app.get("/api/v1/metrics/<metric_id>")
def metric(metric_id):
    domain = DOMAINS.get(metric_id.split("-", 1)[0].lower())
    if domain is None or metric_id not in domain.METRICS:
        raise Invalid("UNKNOWN_METRIC", "指标不存在。", 404)
    return domain.metric(metric_id)
