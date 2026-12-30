# niit_sem7_project

校园自助洗衣房排队与设备故障监测系统，软外01 / LuckyCode。

项目按四个数据域分工：订单 `ord`、设备 `dev`、保洁 `cln`、耗材 `inv`。每个域通过独立数据链路 `CSV → Kafka 生产者 → Flink → MySQL` 产出 2 项实时指标和 8 项离线分析。

## 给陈政铭的设备域联调说明

设备域（邱逸飞分工）位于 `qyf` 分支，可按 PR 合并到 `czm`。代码与验证记录提交 `e840a36`，P5 与根 README 更新提交 `e719220`、`cb76492`。本次不修改订单域运行逻辑，只扩展 Maven 构建 profile 和新增设备域文件。

### 1. 合并后的文件入口

- 设备作业源码：`Flink_Data_Analysis/src/main/java/com/niit/dev/`，入口 `com.niit.dev.DeviceJob`
- 设备建表与查询：`Flink_Data_Analysis/database/dev/`（`schema.sql`、`DEV-01.sql`～`DEV-10.sql`）
- 设备生产者：`Flink_Data_Analysis/producers/dev/replay_samples.py`
- 设备部署配置：`Flink_Data_Analysis/deploy/device.properties`
- 设备单测：`Flink_Data_Analysis/src/test/java/com/niit/dev/DeviceLogicTest.java`
- 详细部署与对账说明：`Flink_Data_Analysis/README-dev.md`
- 阶段文档与证据：`docs/05-编码与单元测试/D09-单元测试报告.docx` 第 4 章、`docs/05-编码与单元测试/P5-AI会话与提示词.md` 第三节、`docs/05-编码与单元测试/evidence/` 下三份设备证据

### 2. 构建与订单域的隔离

在 `Flink_Data_Analysis` 目录执行：

```bash
mvn clean verify          # 默认：订单 JAR target/laundry-ord-1.0.0.jar，入口 com.niit.ord.OrderJob
mvn clean verify -Pdev    # 设备 JAR target/laundry-dev-1.0.0.jar，入口 com.niit.dev.DeviceJob
```

`pom.xml` 默认 profile 保持订单构建不变；联调设备时加 `-Pdev`。

### 3. 联调时使用的接口约定

- Kafka Topic：`laundry_machine_samples`，建议 2 分区；设备消费组 `lucky-dev-v1`
- 设备配置：`deploy/device.properties`
  - Kafka：`192.168.211.128:9092`
  - Checkpoint：`file:///home/niit/flink-checkpoints/devices`，作业并行度 1，30 秒 checkpoint
  - MySQL：`jdbc:mysql://127.0.0.1:3306/lucky_laundry?...`，用户 `lucky_dev`，密码由环境变量 `LUCKY_DEV_DB_PASSWORD` 提供
- 设备表：`dev_sample`、`dev_idle`、`dev_fault`、`dev_reject`；`database/dev/schema.sql` 内含与订单域一致的共享维表 `cfg_site`、`cfg_machine` 和种子数据
- 输入数据：`data/dev/dev_sample.csv`（80,630 行）

### 4. 集群联调步骤

详细命令见 `Flink_Data_Analysis/README-dev.md`，简要顺序：

1. 将 `target/cluster-lib/` 中 Kafka、JDBC、MySQL 依赖补齐到 Flink 集群 `lib/`，重启 Flink。
2. 在 MySQL 执行 `database/dev/schema.sql`，创建 `lucky_dev` 账号并授权四张设备表。
3. 创建/确认 Topic `laundry_machine_samples`，启动 Flink 集群。
4. 设置 `LUCKY_DEV_DB_PASSWORD`，提交 `com.niit.dev.DeviceJob` 和设备配置。
5. 运行设备生产者回放 `data/dev/dev_sample.csv`。
6. 在 MySQL 用 `DEV-01.sql`～`DEV-10.sql` 核对实时表和历史指标。

### 5. 已验证与待联调事项

已验证：

- 默认构建与 `-Pdev` 构建均通过；订单 5 项 + 设备 6 项，共 11 项 JUnit 测试通过
- 设备核心类行覆盖率 189/199（94.97%）
- 本地 MySQL 8.0.33 导入 80,630 行，DEV-03～DEV-10 全区间实测完成；DEV-01/02 通过单测与 Python 复算核对

仍需陈政铭在全局环境确认：

- 在 `niit-master` 的 Rocky/Flink/Kafka 集群实际提交设备作业并核对 `dev_sample`、`dev_idle`、`dev_fault` 落库
- Flink 集群连接器版本、MySQL 账号权限、Kafka 分区与 checkpoint 路径联调
- 四域统一演示流程、成员互审和最终验收登记
- 前端 ECharts 筛选与钻取页面不在本仓库代码范围

## 目录结构

- `docs/`：可行性分析、需求分析、概要设计、详细设计、编码与单元测试阶段文档与证据
- `data/`：四个业务域的模拟数据集与生成脚本
- `Flink_Data_Analysis/`：Maven/Flink 工程、数据库脚本、Kafka 生产者与部署配置
  - 订单域说明：`Flink_Data_Analysis/README.md`
  - 设备域说明：`Flink_Data_Analysis/README-dev.md`
