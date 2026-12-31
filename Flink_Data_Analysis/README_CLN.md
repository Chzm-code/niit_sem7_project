# 李宇希 · 保洁工单分析（CLN）

本模块对应 D03 的保洁分工、D06 的 CLN 状态与窗口以及 D07 的保洁字段。基线环境为 Java 11、Flink 1.17.2、MySQL 8，入口类为 `com.niit.cln.CleaningJob`。

`data/cln/cln_event.csv → producers/cln/replay_cleaning.py → laundry_clean_events → CleaningJob → MySQL`。Python 生产者以 `ticket_id` 为 Kafka 消息 key，并将空 `inspection` 转为 JSON `null`；Flink 作业按 `event_id` 去重、按 `ticket_id` 在 10 秒乱序窗口内重排并校验状态机，通过 JDBC 幂等写入明细、待领快照、5 分钟超时窗与异常隔离表。

| 编号 | 给值班人员看的结果 | 计算位置 |
| --- | --- | --- |
| CLN-01 | 当前站点未接单工单数（含待返工） | Flink 按工单状态增减，汇总写入 `cln_pending` |
| CLN-02 | 每个 5 分钟窗口内超时完工的去重工单数 | Flink SQL 事件时间滚动窗 → `cln_late` |
| CLN-03 | 任务来源结构（ROUTINE / REPORT 占比） | MySQL |
| CLN-04 | 高频区域建单排行（返工不计入建单） | MySQL |
| CLN-05 | 派工响应时长（首次 CLAIM − CREATE 平均分钟数） | MySQL |
| CLN-06 | 各清理项目作业耗时（每轮 FINISH − CLAIM 平均分钟数） | MySQL |
| CLN-07 | 首次验收合格率（首次 INSPECT 为 PASS 的占比） | MySQL |
| CLN-08 | 返工成本（第 2 轮及以后返工累计分钟数） | MySQL |
| CLN-09 | 按建单业务日的高优先级工单占比 | MySQL |
| CLN-10 | 每日 20:00 收班尚未合格关闭工单及滞留账龄（分钟） | MySQL |

## 构建与单元测试

在 `Flink_Data_Analysis` 目录执行：

```bash
mvn -pl laundry-cln clean verify
```

- 业务 JAR 位于 `laundry-cln/target/laundry-cln-1.0.0.jar`（`Main-Class: com.niit.cln.CleaningJob`）。
- 集群连接器与驱动复制到 `laundry-cln/target/cluster-lib/`（Kafka 连接器 1.17.2、JDBC 连接器 3.1.2-1.17、MySQL 驱动 8.0.33）。
- 单元测试报告位于 `laundry-cln/target/surefire-reports/`，JaCoCo 行覆盖率位于 `laundry-cln/target/site/jacoco/index.html`。
- 数据集与 10 项指标独立复算基准可在仓库根目录执行：

```bash
python data/test_peer_datasets.py -v
python data/cln/verify_cleaning_metrics.py
```

## 在集群（niit-master）运行

以下命令从仓库的 Flink_Data_Analysis 目录执行。

1. **初始化数据库与保洁写账号**（复用共享库 `lucky_laundry` 与 `cfg_site`）：

   ```sql
   CREATE DATABASE IF NOT EXISTS lucky_laundry CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
   USE lucky_laundry;
   SOURCE database/cln/schema.sql
   CREATE USER 'lucky_cln'@'localhost' IDENTIFIED BY RANDOM PASSWORD;
   GRANT SELECT ON lucky_laundry.cfg_site TO 'lucky_cln'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.cln_event TO 'lucky_cln'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.cln_pending TO 'lucky_cln'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.cln_late TO 'lucky_cln'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.cln_reject TO 'lucky_cln'@'localhost';
   ```

2. **创建 Kafka Topic**：

   ```bash
   BROKER=192.168.211.128:9092
   "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BROKER" --create --if-not-exists \
     --topic laundry_clean_events --partitions 2 --replication-factor 1
   ```

3. **准备 Checkpoint 目录并提交 Flink 作业**（核对 `deploy/cleaning.properties`）：

   ```bash
   mkdir -p /home/niit/flink-checkpoints/cleaning
   read -rsp '保洁数据库密码：' LUCKY_CLN_DB_PASSWORD; echo
   export LUCKY_CLN_DB_PASSWORD
   "$FLINK_HOME/bin/flink" run -d -c com.niit.cln.CleaningJob \
     laundry-cln/target/laundry-cln-1.0.0.jar --config "$PWD/deploy/cleaning.properties"
   ```

4. **运行 Kafka 生产者回放数据**：

   ```bash
   .venv/bin/python producers/cln/replay_cleaning.py --broker "$BROKER" \
     --csv ../data/cln/cln_event.csv --speed 0 --cursor cleaning.ack.json
   ```

   演示持续流量时使用 `--speed 120`（每真实 1 秒回放 2 分钟业务时间）。

5. **执行 MySQL 10 项指标核对**：

   ```sql
   USE lucky_laundry;
   SET @site_id='S01', @from_ts='2026-11-16 00:00:00', @to_ts='2026-11-23 00:00:00';
   SOURCE database/cln/CLN-01.sql
   SOURCE database/cln/CLN-02.sql
   SOURCE database/cln/CLN-03.sql
   SOURCE database/cln/CLN-04.sql
   SOURCE database/cln/CLN-05.sql
   SOURCE database/cln/CLN-06.sql
   SOURCE database/cln/CLN-07.sql
   SOURCE database/cln/CLN-08.sql
   SOURCE database/cln/CLN-09.sql
   SOURCE database/cln/CLN-10.sql
   ```

## 七日基准对账参考（2026-11-16 ～ 2026-11-22）

- 基准 CSV 共 168 单、753 条动作（S01 82 单、S02 86 单），27 轮返工、84 次超时完工。
- **CLN-01**：全量入库后两站 `pending_n` 均为 `0`。
- **CLN-02**：S01 有 44 个超时窗（`SUM(late_n)=44`），S02 有 40 个超时窗（`SUM(late_n)=40`）。
- **CLN-03**：S01 `REPORT` 47 单（57.32%）、`ROUTINE` 35 单（42.68%）；S02 `REPORT` 42 单（48.84%）、`ROUTINE` 44 单（51.16%）。
- **CLN-04**：S01 `DESK(29) > DRUM(28) > FLOOR(25)`；S02 `DESK(38) > FLOOR(27) > DRUM(21)`。
- **CLN-05**：S01 平均 10.2439 分钟；S02 平均 10.2093 分钟。
- **CLN-06**：S01 `CLEAN 17.4286 / DISINFECT 17.8621 / MOP 18.7949` 分钟；S02 `CLEAN 18.6765 / DISINFECT 16.6765 / MOP 17.0968` 分钟。
- **CLN-07**：S01 首次合格 68/82（82.93%）；S02 首次合格 73/86（84.88%）。
- **CLN-08**：S01 返工 14 轮累计 276.0000 分钟；S02 返工 13 轮累计 270.0000 分钟。
- **CLN-10**：7 个收班点 20:00 未结快照 S01 合计 7 条、S02 合计 3 条。
