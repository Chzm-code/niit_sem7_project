# P6 测试证据

| 文件 | 来源与用途 |
| --- | --- |
| `vm-test-note.txt` | 2027-01-01 陈政铭确认四域合并代码已在虚拟机测试。含本轮宿主机连通性记录 |
| `maven-verify.txt`、`com.niit.*LogicTest.txt`、`*-jacoco.csv` | Windows 上对 `51c6f69` 执行 Maven 四模块构建，JUnit 23 项全部通过。各域核心类覆盖率按类的覆盖行数之和除以可执行行数之和 |
| `peer-datasets-verify.txt` | 仓库样本自动检查，4 项全部通过 |
| `cln-cluster-e2e.txt`、`cln-metrics-baseline.txt` | 保洁组员 2026-12-31 Rocky 集群记录和独立复算，来源 `f8ee3bb`、`e04f15f` |
| `inv-cluster-e2e.txt`、`inv-metrics-baseline.txt` | 耗材组员 2026-12-31 Rocky 集群记录和独立复算，来源 `7fd8ea4` |
| `dev-offline-checks.txt` | 设备组员历史指标 MySQL 本地对账，来源 `e840a36` |
| [订单七日对账](../../../Flink_Data_Analysis/README_ORD.md) | 订单工程原有的对账与恢复说明 |

JaCoCo 明细中，核心类统计包括解码、事件或采样模型、重排、校验、状态计算和窗口计算。入口、配置、维表加载及 JDBC 封装属于工程覆盖率分母。

| 域 | JUnit | 核心覆盖行 / 可执行行 |
| --- | --- | --- |
| ORD | 5/5 | 187/199（93.97%） |
| DEV | 6/6 | 189/199（94.97%） |
| CLN | 6/6 | 194/207（93.72%） |
| INV | 6/6 | 193/208（92.79%） |
