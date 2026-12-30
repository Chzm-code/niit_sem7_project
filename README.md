# niit_sem7_project

校园自助洗衣房排队与设备故障监测系统，软外01 / LuckyCode。

项目按四个数据域分工：订单 `ord`、设备 `dev`、保洁 `cln`、耗材 `inv`。每个域通过独立数据链路 `CSV → Kafka 生产者 → Flink → MySQL` 产出 2 项实时指标和 8 项离线分析。

## 目录结构

- `docs/`：可行性分析、需求分析、概要设计、详细设计、编码与单元测试阶段文档（D01～D09、P2～P5 及证据文件）
- `data/`：四个业务域的模拟数据集与生成脚本
- `Flink_Data_Analysis/`：Maven/Flink 工程、数据库脚本、Kafka 生产者与部署配置
  - 订单域说明：`Flink_Data_Analysis/README.md`
  - 设备域说明：`Flink_Data_Analysis/README-dev.md`
- `Flink_Data_Analysis/database/dev/`：设备域建表脚本与 DEV-01～DEV-10 查询
- `Flink_Data_Analysis/src/main/java/com/niit/dev/`：设备域 Flink 作业源码
- `Flink_Data_Analysis/src/test/java/com/niit/dev/`：设备域单元测试

## 构建

在 `Flink_Data_Analysis` 目录执行：

```bash
mvn clean verify          # 订单 JAR：target/laundry-ord-1.0.0.jar
mvn clean verify -Pdev    # 设备 JAR：target/laundry-dev-1.0.0.jar
```

设备域入口为 `com.niit.dev.DeviceJob`，详细部署与核对结果见 `Flink_Data_Analysis/README-dev.md`。
