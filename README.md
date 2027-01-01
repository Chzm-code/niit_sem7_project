# LuckyCode 校园自助洗衣房监测系统

`main` 汇总订单、设备、保洁和耗材四套独立的 Flink 作业及 MySQL 查询。Java 工程、构建和虚拟机配置见 [Flink 分析工程](Flink_Data_Analysis/README.md)。样本在 [data/](data/)，设计与测试材料在 [docs/](docs/)。

[四域 Web 看板](web/README.md)提供四个模块的实时指标、历史查询和明细下钻，通过 MySQL 只读账号连接已落库数据。
