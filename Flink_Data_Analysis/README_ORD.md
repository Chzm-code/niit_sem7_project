# 陈政铭 · 洗衣订单分析

本工程对应 D03 的订单分工、D06 的 ORD 状态与窗口以及 D07 的订单字段。Java 11，Flink 1.17.2，MySQL 8。入口为 `com.niit.ord.OrderJob`。设计基线为本仓库 `stage4-detailed-design`（`46bf24a`）。

`orders.csv → replay_orders.py → laundry_order_events → OrderJob → MySQL`。Python 是 Kafka 生产者，以 `order_id` 为消息 key。Flink 是消费者，在运行中通过 JDBC 写明细、快照、窗口和异常。历史查询直接读取已入库数据。

| 编号 | 给值班人员看的结果 | 计算位置 |
| --- | --- | --- |
| ORD-01 | 当前站点还有几单排队 | Flink 按订单状态增减，由站点汇总到 ord_queue |
| ORD-02 | 每个 5 分钟开洗窗口实际等了多久，有几笔样本 | Flink SQL 事件时间滚动窗 → ord_wait |
| ORD-03 | 每半小时到单量 | MySQL |
| ORD-04 | 按入队日统计取消率，跨日取消归回入队日 | MySQL |
| ORD-05 | 取消前的平均等待分钟数 | MySQL |
| ORD-06 | 完成订单的程序占比 | MySQL |
| ORD-07 | 各程序实际洗涤时长中位数 | MySQL |
| ORD-08 | 按完成日确认的实收金额 | MySQL |
| ORD-09 | 各业务日 20:00 尚在排队或运行的订单 | MySQL |
| ORD-10 | 两站每台机器的日到单量与 S01−S02 负荷差 | MySQL |

## 在 IDEA 或 Maven 构建

打开本目录的 `pom.xml`，项目 SDK 与 Maven 运行 JDK 选 11。用 Maven 工具窗口执行 `clean`、`verify`，或在 Flink_Data_Analysis 目录运行 `mvn -pl laundry-ord clean verify`。业务 JAR 位于 `laundry-ord/target/laundry-ord-1.0.0.jar`。Maven 将集群要核对的连接器和驱动放入 `laundry-ord/target/cluster-lib/`，版本以文件名为准。Kafka 连接器为 1.17.2，JDBC 连接器为 3.1.2-1.17，MySQL 驱动为 8.0.33。单测结果在 `laundry-ord/target/surefire-reports/`，行覆盖率在 `laundry-ord/target/site/jacoco/index.html`。

## 在 niit-master 运行

以下命令从仓库的 Flink_Data_Analysis 目录执行。Kafka、MySQL 和 Flink 使用虚拟机已有的安装和配置。先确认主机地址、Kafka 对外公布的 broker 地址、MySQL 服务及当前 Flink 安装路径。下面以单节点和 `niit` 账号为例。

1. 载入连接器。在 Flink 集群启动前，对照 `laundry-ord/target/cluster-lib/` 与 `$FLINK_HOME/lib/`，补齐缺少的依赖。已有 Kafka/JDBC SQL 胖包或同组件其他版本时，先核对并选择一套兼容依赖。更改共享 lib 后须重启集群，已有作业应先安排保存与恢复。首次使用干净的 Flink 1.17.2 标准发行包可执行以下命令。

   ```bash
   export FLINK_HOME=/usr/local/flink-1.17.2
   java -version
   "$FLINK_HOME/bin/flink" --version
   ls "$FLINK_HOME/lib" laundry-ord/target/cluster-lib
   cp -n laundry-ord/target/cluster-lib/*.jar "$FLINK_HOME/lib/"
   mkdir -p /home/niit/flink-checkpoints/orders
   ```

2. 初始化一次数据库。在 MySQL 管理会话中执行以下命令。把生成的订单账户密码保存在自己的运行环境。目录中共有两张共享维表和四张订单表。两站各四台机器，首次建库的示例配置为每站两台 A 型和两台 B 型。已有维表时核对站点、机器编码及字符排序规则。其他批次的全量重算应换独立库。

   ```sql
   CREATE DATABASE IF NOT EXISTS lucky_laundry CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
   USE lucky_laundry;
   SOURCE database/ord/schema.sql
   CREATE USER 'lucky_ord'@'localhost' IDENTIFIED BY RANDOM PASSWORD;
   GRANT SELECT ON lucky_laundry.cfg_site TO 'lucky_ord'@'localhost';
   GRANT SELECT ON lucky_laundry.cfg_machine TO 'lucky_ord'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.ord_event TO 'lucky_ord'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.ord_queue TO 'lucky_ord'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.ord_wait TO 'lucky_ord'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.ord_reject TO 'lucky_ord'@'localhost';
   ```

3. 启动虚拟机已有的 Kafka 服务，使用与其安装对应的 `KAFKA_HOME`。以下命令创建或检查订单 Topic。首次演示使用空 Topic、空业务表和独立消费组。

   ```bash
   BROKER=192.168.211.128:9092
   "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BROKER" --create --if-not-exists \
     --topic laundry_order_events --partitions 2 --replication-factor 1
   "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BROKER" --describe --topic laundry_order_events
   ```

4. 核对 `deploy/order.properties`。先启动 Flink Standalone（已运行可跳过 start-cluster），再提交作业。该作业并行度为 1，适用于课程单节点。MySQL 地址中的 127.0.0.1 指同一台虚拟机。在提交终端交互输入订单账户密码。

   ```bash
   "$FLINK_HOME/bin/start-cluster.sh"
   read -rsp '订单数据库密码：' LUCKY_ORD_DB_PASSWORD; echo
   export LUCKY_ORD_DB_PASSWORD
   "$FLINK_HOME/bin/flink" run -d -c com.niit.ord.OrderJob \
     laundry-ord/target/laundry-ord-1.0.0.jar --config "$PWD/deploy/order.properties"
   "$FLINK_HOME/bin/flink" list
   ```

5. 运行生产者。订单 CSV 位于仓库的 `data/orders/orders.csv`，本目录使用 `../data/orders/orders.csv`。可复用已有 Python 环境，以下命令使用 Python 3.12 的虚拟环境及本次联调使用的客户端版本。

   ```bash
   python3.12 -m venv .venv
   .venv/bin/pip install kafka-python==3.0.4
   .venv/bin/python producers/ord/replay_orders.py --broker "$BROKER" \
     --csv ../data/orders/orders.csv --speed 0 --cursor orders.ack.json
   ```

   `--speed 0` 用于七日全量核对。演示持续变化时可在新的演示批次中选用 `--speed 120`，表示一秒回放两分钟业务时间。脚本按行等待 Kafka ACK 后推进游标，失败提示 CSV 行号。中断后使用同一参数和游标续传。一个游标只供一个生产进程使用。每个分区均收到模拟时钟心跳，最后一条心跳足以关闭最后一个窗口。

6. 在同一个 MySQL 会话中设置筛选参数，使用对应的查询文件。时间为东八区，区间左闭右开。ORD-01 查询最新状态，ORD-02 按窗口起点筛选，无开洗样本的窗口返回空行集。其他查询按上表口径执行。

   ```sql
   USE lucky_laundry;
   SET @site_id='S01', @from_ts='2026-11-16 00:00:00', @to_ts='2026-11-23 00:00:00';
   SOURCE database/ord/ORD-01.sql
   SOURCE database/ord/ORD-02.sql
   SOURCE database/ord/ORD-08.sql
   ```

## 对账与恢复

- 基准七日 CSV 有 1,008 笔订单、2,861 次动作。其中开洗 845 笔、完成 845 笔、取消 163 笔，实收 3,788.00 元。全量入库后两站队列均为 0。S01 有 407 个非空等待窗口，S02 有 316 个，两站 `SUM(sample_n)` 合计 845。收班清单按「业务日、站点、订单」统计，S01 七天合计 34 条，S02 为 27 条。
- 状态顺序是入队后开洗并完成，或入队后取消。10 秒乱序范围内，同订单同刻优先入队、再开洗、最后完成或取消。首个模拟心跳为每个站点建立零快照，后续心跳不刷新业务快照时间。相同事件 ID 与内容重复时跳过，内容冲突、字段错误或非法跳变进入 `ord_reject`，可按 Topic、分区和 offset 对账。晚于水位线才收到的有效事件写唯一明细并记 `LATE`，需要按 D06 对受影响区间另行复算。
- 每 30 秒尝试一次 checkpoint。用 Flink Web UI 查看成功 checkpoint、Job ID、算子和异常；查实际库表确认结果。成功 checkpoint 包含消费位置和去重、排序、队列、窗口状态。自动恢复由 Flink 执行。手动恢复已停止的作业时，使用同一订单库、配置和兼容 JAR，把实际成功的 checkpoint 路径传给 `flink run -s`。单独从已提交 offset 新建一个空状态作业会丢失订单上下文。
- 本地核对使用 Windows 上隔离启动的 Kafka 2.5.0、Java 11、Flink 1.17.2 与 MySQL 8.0.21。两站十项查询均已和 CSV 独立复算比对；同一文件完整重发后，明细、营业额与窗口样本量稳定。Rocky 虚拟机的版本、Job ID 和实际入库结果须单独记录。
