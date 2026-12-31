#!/usr/bin/env bash
# Run on the Rocky VM from the extracted bundle. Reuses its MySQL and Nginx.
set -euo pipefail
umask 022
fail() { printf '%s\n' "$*" >&2; exit 1; }
[[ $EUID -eq 0 ]] || fail "请使用 sudo bash web/deploy/install.sh"
src=$(cd "$(dirname "$0")/../.." && pwd)
dest=/opt/lucky-orders-web
envfile=/etc/lucky-orders-web.env
unit=lucky-orders-web.service
python_bin=${PYTHON_BIN:-$(command -v python3.12 || command -v python3)}
mysql_bin=${MYSQL_BIN:-$(command -v mysql || true)}
if [[ -z "$mysql_bin" && -x /www/server/mysql/bin/mysql ]]; then mysql_bin=/www/server/mysql/bin/mysql; fi
[[ -x "$mysql_bin" ]] || fail "找不到 MySQL 客户端，请用 MYSQL_BIN 指定绝对路径。"
"$python_bin" -c 'import sys; assert sys.version_info[:2] == (3,12), "部署包需要 Python 3.12"'
nginx_bin=${NGINX_BIN:-$(command -v nginx || true)}
if [[ -z "$nginx_bin" ]]; then
    for candidate in /www/server/nginx/sbin/nginx /usr/local/nginx/sbin/nginx /usr/sbin/nginx; do
        if [[ -x "$candidate" ]]; then nginx_bin=$candidate; break; fi
    done
fi
[[ -x "$nginx_bin" ]] || fail "请用 NGINX_BIN 指定现有 Nginx 的可执行文件。"
nginx_dump=$("$nginx_bin" -T 2>&1) || fail "现有配置未通过 nginx -t，请先检查现有 Nginx。"
vhosts=${NGINX_VHOST_DIR:-}
if [[ -z "$vhosts" ]]; then
    for dir in /www/server/panel/vhost/nginx /etc/nginx/conf.d /usr/local/nginx/conf/vhost; do
        if [[ -d "$dir" && "$nginx_dump" == *"$dir/*.conf"* ]]; then vhosts=$dir; break; fi
    done
    if [[ -z "$vhosts" && -d /etc/nginx/conf.d && "$nginx_dump" == *"include conf.d/*.conf"* ]]; then vhosts=/etc/nginx/conf.d; fi
fi
[[ -d "$vhosts" ]] || fail "请用 NGINX_VHOST_DIR 指定 nginx.conf 的 http 块已包含的 *.conf 目录。"
vhost="$vhosts/lucky-orders-web.conf"
if [[ -e "$vhost" ]] && ! cmp -s "$src/web/deploy/nginx.conf" "$vhost"; then
    fail "已存在内容不同的 $vhost，请先核对。"
fi
if [[ ! -e "$vhost" && ( -n "$(ss -Hltn 'sport = :8088')" || "$nginx_dump" =~ listen[[:space:]]+([^[:space:]]*:)?8088[[:space:]]*\; ) ]]; then
    fail "8088 已在使用，请核对现有站点。"
fi
if [[ -n "$(ss -Hltn 'sport = :8765')" ]] && ! systemctl is-active --quiet "$unit"; then fail "8765 已被其他服务占用。"; fi
[[ -s "$src/web/ui/vendor/echarts.min.js" && -f "$src/web/ui/devices.html" && -f "$src/web/ui/cleaning.html" && -f "$src/web/ui/inventory.html" && -f "$src/web/api/sql/dev/DEV-10.sql" && -f "$src/web/api/sql/cln/CLN-10.sql" && -f "$src/web/api/sql/inv/INV-10.sql" && -f "$src/Flink_Data_Analysis/database/ord/ORD-10.sql" ]] || fail "请完整解压部署源码。"

install -d -m 755 "$dest/web/ui/vendor" "$dest/web/api/sql/dev" "$dest/web/api/sql/cln" "$dest/web/api/sql/inv" "$dest/Flink_Data_Analysis/database/ord"
install -m 644 "$src/web/ui/"*.html "$src/web/ui/"*.css "$src/web/ui/"*.js "$dest/web/ui/"
install -m 644 "$src/web/ui/vendor/"* "$dest/web/ui/vendor/"
install -m 644 "$src/web/api/"*.py "$src/web/api/requirements.txt" "$dest/web/api/"
install -m 644 "$src/web/api/sql/dev/"DEV-*.sql "$dest/web/api/sql/dev/"
install -m 644 "$src/web/api/sql/cln/"CLN-*.sql "$dest/web/api/sql/cln/"
install -m 644 "$src/web/api/sql/inv/"INV-*.sql "$dest/web/api/sql/inv/"
install -m 644 "$src/Flink_Data_Analysis/database/ord/"ORD-*.sql "$dest/Flink_Data_Analysis/database/ord/"
"$python_bin" -m venv "$dest/.venv"
pip_args=()
if [[ -d "$src/wheels" ]]; then pip_args=(--no-index --find-links "$src/wheels"); fi
"$dest/.venv/bin/python" -m pip install "${pip_args[@]}" -r "$dest/web/api/requirements.txt"

admin=${MYSQL_ADMIN_USER:-root}
if [[ ! -f "$envfile" ]]; then
    db_name=${DB_NAME:-lucky_laundry}
    [[ "$db_name" =~ ^[a-zA-Z0-9_]+$ ]] || fail "库名仅支持字母、数字和下划线。"
    password=$("$python_bin" -c 'import secrets;print(secrets.token_hex(28))')
    # Keep credentials for a retry if the database is temporarily unavailable.
    (umask 077; printf 'DB_HOST=127.0.0.1\nDB_PORT=3306\nDB_NAME=%s\nDB_USER=lucky_web_orders\nDB_PASSWORD=%s\n' "$db_name" "$password" > "$envfile")
fi
chmod 600 "$envfile"
set -a
source "$envfile"
set +a
[[ "$DB_NAME" =~ ^[a-zA-Z0-9_]+$ && "$DB_USER" == lucky_web_orders && "$DB_PASSWORD" =~ ^[a-f0-9]{56}$ ]] || fail "请检查 $envfile 的库名及安装器生成的账号配置。"
printf '请输入虚拟机 MySQL 管理账户 %s 的密码（仅交互使用）。\n' "$admin"
# Grant read access only to the shared dimensions and the reporting tables.
report_tables=(cfg_site cfg_machine cfg_sku ord_event ord_queue ord_wait dev_sample dev_idle dev_fault cln_event cln_pending cln_late inv_txn inv_balance inv_burst)
{
    for name in "${report_tables[@]}"; do
        printf 'SELECT 1 FROM `%s`.`%s` LIMIT 0;\n' "$DB_NAME" "$name"
    done
    printf "CREATE USER IF NOT EXISTS 'lucky_web_orders'@'localhost' IDENTIFIED BY '%s';\n" "$DB_PASSWORD"
    for name in "${report_tables[@]}"; do
        printf "GRANT SELECT ON \`%s\`.\`%s\` TO 'lucky_web_orders'@'localhost';\n" "$DB_NAME" "$name"
    done
} | "$mysql_bin" -u "$admin" -p --batch
(cd "$dest/web/api" && "$dest/.venv/bin/python" -c 'from app import database
with database() as cur:
    cur.execute("SELECT COUNT(*) FROM cfg_site"); print("可查询站点数",cur.fetchone())')
install -m 644 "$src/web/deploy/lucky-orders-web.service" "/etc/systemd/system/$unit"
systemctl daemon-reload
systemctl enable "$unit"
systemctl restart "$unit"
for i in {1..15}; do
    if curl -fsS --max-time 3 http://127.0.0.1:8765/api/v1/sites >/dev/null; then break; fi
    sleep 1
done
curl -fsS --max-time 4 http://127.0.0.1:8765/api/v1/sites >/dev/null || fail "API 未就绪，请执行 journalctl -u $unit -n 50。"
new_vhost=0
if [[ ! -e "$vhost" ]]; then install -m 644 "$src/web/deploy/nginx.conf" "$vhost"; new_vhost=1; fi
if ! nginx_dump=$("$nginx_bin" -T 2>&1) || [[ "$nginx_dump" != *"# configuration file $vhost:"* ]]; then
    if [[ $new_vhost == 1 ]]; then rm -f -- "$vhost"; fi
    fail "Nginx 未加载项目配置，请核对 NGINX_VHOST_DIR。"
fi
if ! "$nginx_bin" -s reload; then
    if systemctl cat nginx.service >/dev/null 2>&1; then systemctl start nginx; else "$nginx_bin"; fi
fi
curl -fsS --retry 4 --retry-connrefused http://127.0.0.1:8088/api/v1/sites
curl -fsS --retry 4 --retry-connrefused 'http://127.0.0.1:8088/api/v1/sites?domain=dev'
curl -fsS --retry 4 --retry-connrefused 'http://127.0.0.1:8088/api/v1/sites?domain=cln'
curl -fsS --retry 4 --retry-connrefused 'http://127.0.0.1:8088/api/v1/sites?domain=inv'
printf '\n前端和 API 已通过 Nginx。请从 Windows 访问 http://192.168.211.128:8088/ （以虚拟机实际 IP 为准）。\n'
