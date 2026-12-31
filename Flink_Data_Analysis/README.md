# LuckyCode Flink 分析

校园自助洗衣房排队与设备故障监测系统的四个 Flink 作业。每个作业有自己的 Maven 模块、入口类和 JAR，使用同一套 Java 11、Flink 1.17.2、Kafka 和 MySQL 8 环境。

| 成员 | Maven 模块 | 作业入口 | 虚拟机配置 | 运行与对账 |
| --- | --- | --- | --- | --- |
| 陈政铭 · ORD 订单 | [laundry-ord](laundry-ord/) | com.niit.ord.OrderJob | [order.properties](deploy/order.properties) | [订单](README_ORD.md) |
| 邱逸飞 · DEV 设备 | [laundry-dev](laundry-dev/) | com.niit.dev.DeviceJob | [device.properties](deploy/device.properties) | [设备](README-dev.md) |
| 李宇希 · CLN 保洁 | [laundry-cln](laundry-cln/) | com.niit.cln.CleaningJob | [cleaning.properties](deploy/cleaning.properties) | [保洁](README_CLN.md) |
| 陈家政 · INV 耗材 | [laundry-inv](laundry-inv/) | com.niit.inv.InventoryJob | [inventory.properties](deploy/inventory.properties) | [耗材](README_INV.md) |

## 在本地构建

在本目录执行，Maven 和 IDEA 项目 SDK 均选 Java 11。

```bash
mvn clean verify
mvn -pl laundry-dev clean verify
```

第一条构建四个模块。第二条只构建设备，也可以在对应模块目录直接执行 mvn clean verify。各模块的产物在自己的 target/ 目录，JAR 名称为 laundry-ord-1.0.0.jar、laundry-dev-1.0.0.jar、laundry-cln-1.0.0.jar 和 laundry-inv-1.0.0.jar。集群依赖、JUnit 和 JaCoCo 报告也分别在该模块的 target/ 下。

## 适配虚拟机

1. 按上表打开相应的 properties，核对 kafka.bootstrap、mysql.url、数据库用户名、<域>.group 和 checkpoint.uri。数据库密码通过该文件指定的环境变量传入。
2. 在目标 MySQL 库执行 database/<域>/schema.sql 并授权对应写账号。四域共用 S01、S02；订单与设备还共用机器维表，耗材额外使用物料维表。
3. 按各域运行说明在虚拟机上提交对应 JAR，再由 producers/<域>/ 中的脚本将仓库 data/ 下的 CSV 回放到 Kafka。Flink 计算结果经 JDBC 写入 MySQL。
4. 在同一 MySQL 会话设置 @site_id、@from_ts、@to_ts 后运行 database/<域>/ 下的十项 SQL，核对实时结果表和历史明细。首次完整对账使用独立的回放批次。

代码来源为订单 d361f0d、设备 e840a36（qyf）、保洁 e04f15f 与耗材 7fd8ea4（heith）。
