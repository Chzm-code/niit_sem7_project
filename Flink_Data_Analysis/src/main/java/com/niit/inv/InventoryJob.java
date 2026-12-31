package com.niit.inv;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.*;
import org.apache.flink.types.Row;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.time.Duration;

public final class InventoryJob {
    private InventoryJob() {}

    public static void main(String[] args) throws Exception {
        JobConfig cfg = JobConfig.load(args);
        Catalog dims = Catalog.load(cfg);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(30000);
        env.getCheckpointConfig().setCheckpointStorage(cfg.checkpoint);
        env.getCheckpointConfig()
                .enableExternalizedCheckpoints(
                        CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(5, 5000L));
        OffsetsInitializer offsets =
                cfg.offset.equals("earliest")
                        ? OffsetsInitializer.earliest()
                        : cfg.offset.equals("latest")
                                ? OffsetsInitializer.latest()
                                : OffsetsInitializer.committedOffsets(OffsetResetStrategy.NONE);
        KafkaSource<Event> source =
                KafkaSource.<Event>builder()
                        .setBootstrapServers(cfg.brokers)
                        .setTopics(cfg.topic)
                        .setGroupId(cfg.group)
                        .setStartingOffsets(offsets)
                        .setDeserializer(new EventDecoder(dims))
                        .build();
        DataStream<Event> input =
                env.fromSource(
                                source,
                                WatermarkStrategy.<Event>forBoundedOutOfOrderness(
                                                Duration.ofSeconds(10))
                                        .withTimestampAssigner(
                                                (e, t) -> e.reject == null ? e.ms : Long.MIN_VALUE),
                                "Kafka " + cfg.topic)
                        .uid("kafka");
        DataStream<Event> guarded =
                input.filter(e -> e.reject == null && !e.heartbeat)
                        .keyBy(e -> e.id)
                        .process(new EventGuard())
                        .uid("unique-id");
        DataStream<Event> ordered =
                guarded.filter(e -> e.reject == null)
                        .keyBy(e -> e.key)
                        .process(new OrderedEvents())
                        .uid("ordered-state");
        DataStream<Event> clean = ordered.filter(e -> e.reject == null);
        DataStream<Event> problems =
                input.filter(e -> e.reject != null)
                        .union(
                                guarded.filter(e -> e.reject != null),
                                ordered.filter(e -> e.reject != null));
        Mysql.write(
                problems.map(e -> Row.of(e.topic, e.partition, e.offset, e.id, e.reject))
                        .returns(Types.GENERIC(Row.class)),
                cfg,
                "inv_reject",
                "topic partition_id kafka_offset event_key reason",
                3);
        Mysql.write(
                clean.union(problems.filter(e -> "LATE".equals(e.reject)))
                        .map(Mysql::detail)
                        .returns(Types.GENERIC(Row.class)),
                cfg,
                "inv_txn",
                String.join(" ", Event.COLUMNS),
                1);
        Mysql.write(
                clean.keyBy(e -> e.key)
                        .process(new BalanceTracker())
                        .returns(Types.GENERIC(Row.class))
                        .uid("balance-tracker"),
                cfg,
                "inv_balance",
                "site_id sku qty as_of",
                2);
        BurstWindow.register(clean, dims, cfg);
        env.execute("LuckyCode-INV");
    }
}
