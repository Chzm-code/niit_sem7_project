# LuckyCode 洗衣运营台

同一套 Web 入口展示订单 ORD、设备 DEV、保洁 CLN、耗材 INV 四个域，各有十项指标。Nginx 在 **8088** 端口提供网页、ECharts 和同源 API 代理。Gunicorn 在虚拟机回环地址 **127.0.0.1:8765** 运行 Flask，通过只读 MySQL 账户查询。

| 模块 | 页面和前端 | 后端 |
| --- | --- | --- |
| 陈政铭 · 订单 | `web/ui/index.html`、`web/ui/orders.js` | `web/api/orders.py` |
| 邱逸飞 · 设备 | `web/ui/devices.html`、`web/ui/devices.js` | `web/api/devices.py` |
| 李宇希 · 保洁 | `web/ui/cleaning.html`、`web/ui/cleaning.js` | `web/api/cleaning.py` |
| 陈家政 · 耗材 | `web/ui/inventory.html`、`web/ui/inventory.js` | `web/api/inventory.py` |

`web/ui/common.js` 和 `style.css` 提供共用界面组件。`web/api/app.py` 注册路由，`common.py` 处理只读连接、筛选、时间和分页。订单 SQL 沿用 `Flink_Data_Analysis/database/ord/`。设备、保洁和耗材的 Web 查询位于 `web/api/sql/{dev,cln,inv}/`，与 `Flink_Data_Analysis/database/` 下相应 SQL 一致。修改指标口径时同步更新 Web 查询。

## 从 Windows 部署到 Rocky 虚拟机

1. 启动 niit-master，确认 Windows 能通过 SSH 登录。按 [四个 Flink 作业的运行说明](../Flink_Data_Analysis/README.md) 在同一个 MySQL 库内依次执行 `database/ord/schema.sql`、`database/dev/schema.sql`、`database/cln/schema.sql`、`database/inv/schema.sql`。部署 Web 可使用空业务表。看实时结果时，分别提交四个 Flink JAR，并运行各自的 Kafka 生产者。

2. 上传本版 `web/` 整棵目录，并保留同一根目录下的 `Flink_Data_Analysis/database/ord/ORD-*.sql`。在 Rocky 上进入上传的源码根目录执行。

   ```bash
   sudo bash web/deploy/install.sh
   ```

   安装器需要 Python 3.12（含 venv/ensurepip）、MySQL 8 客户端、现成的 Nginx、systemd 和 curl。按提示输入 MySQL 管理员密码，Web 只读账户的密码由安装器生成。如果部署目录有 Rocky x86_64、Python 3.12 对应的 `wheels/`，脚本会离线安装。否则从软件源安装。

   脚本自动识别常见系统 Nginx 和宝塔 Nginx 安装，在当前 http 块已包含的目录中增加独立的 `lucky-orders-web.conf`。如果识别失败，用实际路径重试，例如宝塔环境可执行：

   ```bash
   sudo env NGINX_BIN=/www/server/nginx/sbin/nginx \
     NGINX_VHOST_DIR=/www/server/panel/vhost/nginx \
     bash web/deploy/install.sh
   ```

   默认连接本机 3306 的 `lucky_laundry`。如果 Flink 写入单独的批次库，首次安装时使用 `sudo env DB_NAME=实际库名 bash web/deploy/install.sh`。已有配置时，以 `/etc/lucky-orders-web.env` 为准。切换批次可用 `sudoedit /etc/lucky-orders-web.env` 修改 DB_NAME 后重跑安装脚本以授权新库，并核对前台业务日期。

3. 在 **Windows 浏览器** 打开 **http://192.168.211.128:8088/**。同一条网络上能访问该虚拟机的设备也可打开这个地址。这个地址属于虚拟机私网；老师从外网访问时，需要已有 VPN、反向代理或获准使用的隧道，将入口指向虚拟机的 8088 端口。实际外网地址需在该网络上实测。

## 页面怎么用

从侧栏在订单运营、设备监测、保洁工单和耗材库存之间切换。两页各自默认使用对应数据域最近有明细的日期，并共用当前会话选择的站点。

- **订单总览**。首次打开自动选第一个站点及该站最近有明细的业务日，空库使用东八区当日。左侧两张卡每 5 秒读取最新队列快照及最近一个有样本且已关闭的 5 分钟等待窗口，并显示业务时刻；超过 5 分钟时标注历史。右侧两张卡和图表按筛选时段读取，手动刷新可重新查询全部。切换站点立即生效；修改日期后点击“应用筛选”。日期按东八区解释，页面所选结束日包含整日。
- **指标分析**。下拉选择 ORD-01 当前排队、02 开洗平均等待、03 半小时到单量、04 排队取消率、05 放弃前等待、06 程序需求结构、07 洗涤时长中位数、08 每日实收、09 收班未结清单、10 跨站机器负荷。实时指标每 5 秒刷新，范围无样本时显示空状态或“—”。
- **订单明细**。按订单号、动作筛选，使用上一页、下一页查看。点击指标结果的“查看明细”会保留站点及相应时间、程序或订单条件。等待窗口下钻显示该窗口开洗事件；取消率下钻显示入队日对应的入队样本；收班快照下钻定位决定 20:00 状态的那次动作。在订单明细中点击“清除条件”可回到全局日期范围。
- **演示**。完整七日样本为 2026-11-16 至 11-22，两站共 1,008 单、实收 3,788.00 元，全部事件处理完后两站排队数均为 0。要展示人数随业务变化，在独立演示批次用订单工程生产者按倍速回放。浏览器读取已落库结果，Flink 和生产者的启动方式见订单工程 README。

- **设备监测**（`/devices.html`）。读取 `dev_idle` 的最新一分钟空闲和未知台数，显示窗口结束时刻。趋势和故障告警按日期筛选，实时部分每 5 秒刷新。故障原因和完整率来自设备历史查询。
- **设备指标与采样明细**。在侧栏进入 DEV-01～10。故障告警可按窗口、机器和故障码追到 `dev_sample`。明细支持机器、状态、故障码筛选和分页。设备历史查询按东八区整日筛选。

## 服务、路径与故障定位

| 项目 | 位置或运行方式 |
| --- | --- |
| 部署源文件 | /home/niit/lucky-orders-web |
| Nginx 静态根目录 | /opt/lucky-orders-web/web/ui |
| Flask 与 Python 环境 | /opt/lucky-orders-web/web/api，/opt/lucky-orders-web/.venv |
| 后端服务 | lucky-orders-web.service，由安装器启用开机自启 |
| MySQL 配置 | /etc/lucky-orders-web.env，root 可读；Web 账户仅获维表与展示所需业务表的 SELECT 权限 |
| Nginx 网站 | 已有 Nginx 的 vhost 目录内 lucky-orders-web.conf；原端口和站点继续由原配置提供 |

在虚拟机内按以下顺序检查。第一条直接检查后端与数据库，第二条还经过 Nginx。两条都成功而 Windows 访问失败时，从 Windows 检查到虚拟机 8088 的连通性和网卡地址。

```bash
curl -fsS http://127.0.0.1:8765/api/v1/sites
curl -fsS http://127.0.0.1:8088/api/v1/sites
curl -fsS 'http://127.0.0.1:8088/api/v1/sites?domain=dev'
curl -fsS 'http://127.0.0.1:8088/api/v1/sites?domain=cln'
curl -fsS 'http://127.0.0.1:8088/api/v1/sites?domain=inv'
systemctl status lucky-orders-web --no-pager
sudo journalctl -u lucky-orders-web -n 50 --no-pager
ss -ltn | grep -E ':(8088|8765) '
```

- **502**：先确认 Gunicorn 正在运行、回环地址的 API 可访问，再检查当前 Nginx 转发配置。
- **503 / DB_UNAVAILABLE**：检查 MySQL 服务、库名、表、只读账户和授权，修改配置后执行 `sudo systemctl restart lucky-orders-web`。
- **有页面但没有数据**：核对 Flink 和 Web 的库名、UI 的站点与业务日期。排队来自 ord_queue，平均等待来自 ord_wait，需水位线关窗并完成 JDBC 写入；订单历史指标来自 ord_event。设备实时指标来自 dev_idle、dev_fault，设备历史与下钻采样来自 dev_sample。样本的日期与虚拟机当天可能不同。
- **安装器提示端口被占用**：检查已有服务，确认 8088、8765 可供本项目使用后重试。若 Nginx 由宝塔管理，按原管理方式确认其开机启动。

## API 对接

| 路径 | 参数与返回 |
| --- | --- |
| GET /api/v1/sites | 默认返回订单站点，`domain=dev` 返回设备站点。rows 含站点名称、编码及最近明细时间 last_event |
| GET /api/v1/metrics/ORD-01～ORD-10 | 白名单路径，每次一个指标。必填 site_id；除当前队列外，传 from、to，左闭右开，最多 366 天。返回 id、unit、rows、as_of。ORD-02 的 latest=1 用于独立于日期的最新窗口卡片 |
| GET /api/v1/events/ord | 必填 site_id、from、to。可选 order_id、machine_id、program、event_type；limit 默认 50，最大 200。按 event_time、event_id 升序，下一页使用原筛选条件和 next_cursor |
| GET /api/v1/metrics/DEV-01～DEV-10 | 必填 site_id、from、to。DEV-01 可用 latest=1 直接读取最新一分钟窗口。DEV-02 读取五分钟故障窗口。返回 id、unit、rows、as_of |
| GET /api/v1/events/dev | 必填 site_id、from、to。可选 machine_id、model、state、fault_code，沿用同一 limit 和 next_cursor 约定，按 sample_time、sample_id 升序 |
| GET /api/v1/metrics/CLN-01～CLN-10 | 必填 site_id；除 CLN-01 当前未接单外，传 from、to，左闭右开，最多 366 天。CLN-02 可传 latest=1 读取最新超时窗。返回 id、unit、rows、as_of |
| GET /api/v1/events/cln | 必填 site_id、from、to。可选 ticket_id、zone、task_type、source、priority、action、inspection。late_only=1 返回超时完工，按 event_time、event_id 升序分页 |
| GET /api/v1/metrics/INV-01～INV-10 | 必填 site_id；除 INV-01 当前余额外，传 from、to，左闭右开，最多 366 天。INV-02 可传 latest=1 读取最新集中领用告警。返回 id、unit、rows、as_of |
| GET /api/v1/events/inv | 必填 site_id、from、to。可选 txn_id、sku、kind，按 event_time、txn_id 升序分页 |

as_of 为东八区业务时间。快照取最近一次应用的业务时刻，窗口取返回窗口的最新结束时刻；历史查询在有结果时附该站最近明细时间，以反映数据来源的新鲜度。前端生成带时区的参数；手工用 URL 拼接时将加号编码为 %2B，或使用 curl 的 --data-urlencode。

```bash
curl -G http://127.0.0.1:8088/api/v1/metrics/ORD-02 \
  --data-urlencode 'site_id=S01' \
  --data-urlencode 'from=2026-11-16T08:00:00+08:00' \
  --data-urlencode 'to=2026-11-16T09:00:00+08:00'
```
