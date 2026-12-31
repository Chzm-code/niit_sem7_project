# 陈家政 · 耗材库存分析（INV）

本模块对应 D03 的耗材分工、D06 的 INV 余额与集中领用窗口以及 D07 的耗材字段。基线环境为 Java 11、Flink 1.17.2、MySQL 8，入口类为 `com.niit.inv.InventoryJob`。

`data/inv/inv_txn.csv → producers/inv/replay_inventory.py → laundry_stock_txns → InventoryJob → MySQL`。Python 生产者以 `site_id:sku` 为 Kafka 消息 key，将 `qty_delta` 转为有符号整数、`unit_cost` 保留两位小数字符串；Flink 作业按 `txn_id` 去重、按 `site_id:sku` 在 10 秒乱序窗口内重排并校验单次期初与每步非负余额，通过 JDBC 幂等写入流水明细、当前余额、5 分钟集中领用告警与异常隔离表。

| 编号 | 给值班人员看的结果 | 计算位置 |
| --- | --- | --- |
| INV-01 | 当前站点各物料库存余额 | Flink 按唯一流水累加写入 `inv_balance` |
| INV-02 | 5 分钟窗口同站同物料领用量超阈值提醒 | Flink SQL 事件时间滚动窗 → `inv_burst` |
| INV-03 | 日消耗量（仅汇总正常领用 USE） | MySQL |
| INV-04 | 补货间隔（相邻到货 RECEIPT 平均天数） | MySQL |
| INV-05 | 损耗率（报损量 / (领用量 + 报损量)） | MySQL |
| INV-06 | 盘点偏差（ADJUST 绝对值累计） | MySQL |
| INV-07 | 缺货时长（归零至下次转正累计分钟数） | MySQL |
| INV-08 | 库存覆盖天数（期末余额 / 近 7 个完整日均领用） | MySQL |
| INV-09 | 领用成本（领用绝对量 × 当笔标准单价） | MySQL |
| INV-10 | 高频小批补货（低于 `cfg_sku.batch_qty` 的到货次数） | MySQL |

## 构建与单元测试

在 `Flink_Data_Analysis` 目录执行：

```bash
mvn -pl laundry-inv clean verify
```

- 业务 JAR 位于 `laundry-inv/target/laundry-inv-1.0.0.jar`（`Main-Class: com.niit.inv.InventoryJob`）。
- 10 项指标独立复算基准可在仓库根目录执行 `python data/inv/verify_inventory_metrics.py`。

## 在集群（niit-master）运行

以下命令从仓库的 Flink_Data_Analysis 目录执行。

1. **初始化数据库与耗材写账号**：

   ```sql
   USE lucky_laundry;
   SOURCE database/inv/schema.sql
   CREATE USER 'lucky_inv'@'%' IDENTIFIED WITH mysql_native_password BY '<密码>';
   GRANT SELECT ON lucky_laundry.cfg_site TO 'lucky_inv'@'%';
   GRANT SELECT ON lucky_laundry.cfg_sku TO 'lucky_inv'@'%';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.inv_txn TO 'lucky_inv'@'%';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.inv_balance TO 'lucky_inv'@'%';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.inv_burst TO 'lucky_inv'@'%';
   GRANT SELECT, INSERT, UPDATE ON lucky_laundry.inv_reject TO 'lucky_inv'@'%';
   ```

2. **创建 Kafka Topic**：

   ```bash
   BROKER=192.168.211.128:9092
   "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BROKER" --create --if-not-exists \
     --topic laundry_stock_txns --partitions 2 --replication-factor 1
   ```

3. **提交 Flink 作业**：

   ```bash
   mkdir -p /home/niit/flink-checkpoints/inventory
   read -rsp '耗材数据库密码：' LUCKY_INV_DB_PASSWORD; echo
   export LUCKY_INV_DB_PASSWORD
   "$FLINK_HOME/bin/flink" run -d -c com.niit.inv.InventoryJob \
     laundry-inv/target/laundry-inv-1.0.0.jar --config "$PWD/deploy/inventory.properties"
   ```

4. **运行 Kafka 生产者**：

   ```bash
   .venv/bin/python producers/inv/replay_inventory.py --broker "$BROKER" \
     --csv ../data/inv/inv_txn.csv --speed 0 --cursor inventory.ack.json
   ```

## 七日基准对账参考（2026-11-16 ～ 2026-11-22）

- 基准 CSV 共 342 行（6 笔期初 OPEN + 336 笔变动）。
- **INV-01**：期末余额 S01 为 `BAG 14 / DET 12 / PAD 67`，S02 为 `BAG 25 / DET 13 / PAD 69`。
- **INV-02**：两站各 21 个集中领用告警窗口（3 种物料 × 7 天）。
- **INV-07**：首日 S01 DET 08:16:13 归零、09:01:40 到货恢复，七日累计缺货 S01 `BAG 45.3667 / DET 90.2333 / PAD 44.4000` 分钟。
- **INV-09**：S01 领用成本 `BAG 223.50 / DET 146.00 / PAD 144.00` 元；S02 `BAG 196.50 / DET 152.00 / PAD 138.40` 元。
