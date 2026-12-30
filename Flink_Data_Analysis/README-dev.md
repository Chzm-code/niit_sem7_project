# 邱逸飞 · 设备监测分析

本工程对应 D03 的设备分工、D06 的 DEV 状态与窗口以及 D07 的设备字段。Java 11，Flink 1.17.2，MySQL 8。入口为 `com.niit.dev.DeviceJob`。设计基线为本仓库 `stage4-detailed-design`（`46bf24a`）。

`dev_sample.csv → replay_samples.py → laundry_machine_samples → DeviceJob → MySQL`。Python 是 Kafka 生产者，以 `machine_id` 为消息 key。Flink 是消费者，在运行中通过 JDBC 写明细、空闲快照、故障窗口和异常。历史查询直接读取已入库数据。

| 编号 | 给值班人员看的结果 | 计算位置 |
| --- | --- | --- |
| DEV-01 | 各站最近一分钟的空闲台数与未知台数 | Flink 1 分钟事件时间窗内每机取最后采样 → dev_idle |
| DEV-02 | 5 分钟内同机同码归并后的故障告警 | Flink SQL 5 分钟事件时间滚动窗 → dev_fault |
| DEV-03 | 运行时长占有效观测时长的比例 | MySQL |
| DEV-04 | 故障原因构成（按进入故障或换码计次） | MySQL |
| DEV-05 | 故障与维修造成的停机机器小时 | MySQL |
| DEV-06 | 从首次故障到进入维修的平均响应分钟数，未维修单列 | MySQL |
| DEV-07 | 修复后 24 小时内同码复发率，缺观测单列 | MySQL |
| DEV-08 | 按机型统计每运行小时耗电量（kWh/运行小时） | MySQL |
| DEV-09 | 空闲期耗电占总耗电的比例 | MySQL |
| DEV-10 | 运营时段内采样完整率 | MySQL |

## 在 IDEA 或 Maven 构建

打开本目录的 `pom.xml`，项目 SDK 与 Maven 运行 JDK 选 11。用 Maven 工具窗口执行 `clean`、`verify`，或在本目录运行以下命令之一。默认配置构建订单 JAR；`-Pdev` 构建设备 JAR。

```bash
mvn clean verify            # 订单 JAR: target/laundry-ord-1.0.0.jar
mvn clean verify -Pdev      # 设备 JAR: target/laundry-dev-1.0.0.jar
```

Maven 将集群要核对的连接器和驱动放入 `target/cluster-lib/`，版本以文件名为准。Kafka 连接器为 1.17.2，JDBC 连接器为 3.1.2-1.17，MySQL 驱动为 8.0.33。单测结果在 `target/surefire-reports/`，行覆盖率在 `target/site/jacoco/index.html`。

## 在 niit-master 运行

以下命令从部署包解压后的目录执行。Kafka、MySQL 和 Flink 使用虚拟机已有的安装和配置。先确认主机地址、Kafka 对外公布的 broker 地址、MySQL 服务及当前 Flink 安装路径。下面以单节点和 `niit` 账号为例。

1. 载入连接器。在 Flink 集群启动前，对照 `target/cluster-lib/` 与 `$FLINK_HOME/lib/`，补齐缺少的依赖。已有 Kafka/JDBC SQL 胖包或同组件其他版本时，先核对并选择一套兼容依赖。更改共享 lib 后须重启集群，已有作业应先安排保存与恢复。首次使用干净的 Flink 1.17.2 标准发行包可执行以下命令。

   ```bash
   export FLINK_HOME=/usr/local/flink-1.17.2
   java -version
   "$FLINK_HOME/bin/flink" --version
   ls "$FLINK_HOME/lib" target/cluster-lib
   cp -n target/cluster-lib/*.jar "$FLINK_HOME/lib/"
   mkdir -p /home/niit/flink-checkpoints/devices
   ```

2. 初始化一次数据库。在 MySQL 管理会话中执行以下命令。把生成的设备账户密码保存在自己的运行环境。`database/dev/schema.sql` 含两张共享维表和四张设备表；若订单域已建共享维表，重复执行会保留原有站点名和机器配置。已有维表时核对站点、机器编码及字符排序规则。其他批次的全量重算应换独立库。

   ```sql
   CREATE DATABASE IF NOT EXISTS lucky_laundry CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
   USE lucky_laundry;
   SOURCE database/dev/schema.sql
   CREATE USER 'lucky_dev'@'localhost' IDENTIFIED BY RANDOM PASSWORD;
   GRANT SELECT ON lucky_laundry.cfg_site TO 'lucky_dev'@'localhost';
   GRANT SELECT ON lucky_laundry.cfg_machine TO 'lucky_dev'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.dev_sample TO 'lucky_dev'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.dev_idle TO 'lucky_dev'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.dev_fault TO 'lucky_dev'@'localhost';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.dev_reject TO 'lucky_dev'@'localhost';
   ```

3. 启动虚拟机已有的 Kafka 服务，使用与其安装对应的 `KAFKA_HOME`。以下命令创建或检查设备 Topic。首次演示使用空 Topic、空业务表和独立消费组。

   ```bash
   BROKER=192.168.211.128:9092
   "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BROKER" --create --if-not-exists \
     --topic laundry_machine_samples --partitions 2 --replication-factor 1
   "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BROKER" --describe --topic laundry_machine_samples
   ```

4. 核对 `deploy/device.properties`。先启动 Flink Standalone（已运行可跳过 start-cluster），再提交作业。该作业并行度为 1，适用于课程单节点。MySQL 地址中的 127.0.0.1 指同一台虚拟机。在提交终端交互输入设备账户密码。

   ```bash
   "$FLINK_HOME/bin/start-cluster.sh"
   read -rsp '设备数据库密码：' LUCKY_DEV_DB_PASSWORD; echo
   export LUCKY_DEV_DB_PASSWORD
   "$FLINK_HOME/bin/flink" run -d -c com.niit.dev.DeviceJob \
     target/laundry-dev-1.0.0.jar --config "$PWD/deploy/device.properties"
   "$FLINK_HOME/bin/flink" list
   ```

5. 运行生产者。部署包中的 CSV 在 `data/dev/dev_sample.csv`，从仓库内的 Maven 工程运行时用 `../data/dev/dev_sample.csv`。可复用已有 Python 环境，以下命令使用 Python 3.12 的虚拟环境及本次联调使用的客户端版本。

   ```bash
   python3.12 -m venv .venv
   .venv/bin/pip install kafka-python==3.0.4
   .venv/bin/python producers/dev/replay_samples.py --broker "$BROKER" \
     --csv data/dev/dev_sample.csv --speed 0 --cursor dev.ack.json
   ```

   `--speed 0` 用于七日全量核对。演示持续变化时可在新的演示批次中选用 `--speed 120`，表示一秒回放两分钟业务时间。脚本按行等待 Kafka ACK 后推进游标，失败提示 CSV 行号。中断后使用同一参数和游标续传。一个游标只供一个生产进程使用。生产者按业务分钟为每个分区发送模拟时钟心跳，跨运营日收班时发送收班心跳并跳过夜间空窗，最后一条心跳足以关闭最后一个窗口。

6. 在同一个 MySQL 会话中设置筛选参数，使用对应的查询文件。时间为东八区，区间左闭右开。DEV-01/02 为 Flink 实时结果表；无故障的 5 分钟窗口没有结果行；DEV-03～DEV-10 读取 `dev_sample` 明细。`DEV-07` 分母为零时 `recur_pct` 返回 null。

   ```sql
   USE lucky_laundry;
   SET @site_id='S01', @from_ts='2026-11-16 00:00:00', @to_ts='2026-11-23 00:00:00';
   SOURCE database/dev/DEV-01.sql;
   SOURCE database/dev/DEV-02.sql;
   SOURCE database/dev/DEV-05.sql;
   SOURCE database/dev/DEV-08.sql;
   ```

## 对账与恢复

- **输入数据**：七日窗口 2026-11-16 至 11-22，每日 08:00–20:00，每台机器每 30 秒一个槽。2 站 × 4 台 × 12 小时 × 120 槽 × 7 天 = 80,640 个应采槽；默认批次实采 80,630 行，缺 10 槽（S01-M04 在 11-16 08:00:00、08:00:30 缺 2 槽；S02 四台机器在 11-16 08:10:00、08:10:30 各缺 2 槽，共 8 槽）。状态总量 IDLE 32,329、RUN 47,421、FAULT 330、REPAIR 550。
- **DEV-01 空闲窗口**：每站每分钟一行，7 天共 2 站 × 7 天 × 720 分钟 = 10,080 行。窗内每机取最后采样，仅最后状态为 `IDLE` 计入空闲；配置机器 4 台减窗内出现机器数为未知。手工核对：11-16 08:00 S01 空闲 2、未知 1（M01/M02 空闲，M03 故障，M04 缺采）；11-16 08:10 S02 四台均缺采，空闲 0、未知 4（该窗由站点时钟补齐）；11-16 08:10 S01 最后状态 M01 RUN、其余 IDLE，空闲 3、未知 0。
- **DEV-02 故障告警**：只归并 `state='FAULT'` 的采样（维修 REPAIR 不计入观测次数）。七日共 118 条告警（S01 59、S02 59），`SUM(sample_n)=330` 等于 FAULT 采样总数；观测次数分布：3 次 102 条、2 次 8 条、1 次 8 条。手工核对：11-16 08:00 窗 S01-M03 MOTOR 共 3 次观测，首次 08:00:00、末次 08:01:00，窗口 08:00–08:05，as_of 08:05:00。
- **离线 SQL 实测**：在 MySQL 8.0.33 建表并导入 80,630 行后，以 `@from_ts='2026-11-16 00:00:00'`、`@to_ts='2026-11-23 00:00:00'` 实跑 DEV-03～DEV-10，结果见下表（与 `data/dev/README.md` 的缺槽和手算说明一致）。

| 编号 | S01 实测 | S02 实测 |
| --- | --- | --- |
| DEV-03 `run_pct` | 67.65 | 49.98 |
| DEV-04 `fault_n` | MOTOR 29、DRAIN 25 | DRAIN 28、MOTOR 28 |
| DEV-05 `lost_hours` 按日 | 11-16～19 与 21、22 各 0.5333；11-20 为 0.4000 | 七天均 0.5333 |
| DEV-06 | repaired 54，repair_min 1.5000，unrepaired 0 | repaired 56，repair_min 1.5000，unrepaired 0 |
| DEV-07 | 观察满 24h 46，同码复发 27，58.70%，缺观测 8 | 观察满 24h 48，同码复发 39，81.25%，缺观测 8 |
| DEV-08 `kwh_per_hour` | A：0.5937（67.0028 kWh / 112.8500 h）；B：0.7125（81.5361 / 114.4417） | A：0.5945（50.0229 / 84.1417）；B：0.7130（59.7109 / 83.7417） |
| DEV-09 `idle_wh_pct` | 0.59（884.52 / 149,489.86 Wh） | 1.24（1,380.74 / 111,183.68 Wh） |
| DEV-10 `coverage_pct` | 40,318 / 40,320 = 100.00（99.995 四舍五入） | 40,312 / 40,320 = 99.98 |

两站合计 DEV-10 为 80,630 / 80,640 = 99.99%。

- **状态与去重**：10 秒乱序范围内按 `sample_time` 缓存重排，同刻按 offset 排序。相同 `sample_id` 且内容一致的重复消息跳过；同 ID 不同内容进入 `dev_reject` 记 `ID_CONFLICT`；字段错误或非法状态/故障码组合进入 `dev_reject`。晚于水位线才收到的有效事件写唯一明细并记 `LATE`，需要按 D06 对受影响区间另行复算。
- **单元测试与覆盖率**：`DeviceLogicTest` 6 项用例覆盖解码与字段校验、重复/冲突/迟到隔离、同刻重排、DEV-01 最后采样与空窗补齐、DEV-02 同机同码 5 分钟归并；与订单 5 项合计 11 项全部通过。设备核心类行覆盖率 189/199 = 94.97%（`SampleDecoder` 95.77%、`SampleGuard` 100%、`OrderedSamples` 86.36%、`IdleWindow` 100%、`FaultWindow` 91.18%、`Sample` 93.75%），均超过 D04 QA-01 的 60% 门槛。入口组装、配置、维表和 JDBC 写入未计入核心类。Rocky 集群提交和真实入库证据仍待在 `niit-master` 上运行后登记。
- **恢复**：每 30 秒尝试一次 checkpoint。用 Flink Web UI 查看成功 checkpoint、Job ID、算子和异常；查实际库表确认结果。成功 checkpoint 包含消费位置和去重、排序、空闲窗口与故障窗口状态。自动恢复由 Flink 执行。手动恢复已停止的作业时，使用同一设备库、配置和兼容 JAR，把实际成功的 checkpoint 路径传给 `flink run -s`。单独从已提交 offset 新建一个空状态作业会丢失设备上下文。