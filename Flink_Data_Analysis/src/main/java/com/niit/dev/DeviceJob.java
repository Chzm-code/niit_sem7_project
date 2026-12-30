package com.niit.dev;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.*;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.time.Duration;

public final class DeviceJob {
    private DeviceJob() {}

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
        KafkaSource<Sample> source =
                KafkaSource.<Sample>builder()
                        .setBootstrapServers(cfg.brokers)
                        .setTopics(cfg.topic)
                        .setGroupId(cfg.group)
                        .setStartingOffsets(offsets)
                        .setDeserializer(new SampleDecoder(dims))
                        .build();
        DataStream<Sample> input =
                env.fromSource(
                                source,
                                WatermarkStrategy.<Sample>forBoundedOutOfOrderness(
                                                Duration.ofSeconds(10))
                                        .withTimestampAssigner(
                                                (e, t) -> e.reject == null ? e.ms : Long.MIN_VALUE),
                                "Kafka " + cfg.topic)
                        .uid("kafka");
        DataStream<Sample> guarded =
                input.filter(e -> e.reject == null && !e.heartbeat)
                        .keyBy(e -> e.id)
                        .process(new SampleGuard())
                        .uid("unique-id");
        DataStream<Sample> ordered =
                guarded.filter(e -> e.reject == null)
                        .keyBy(e -> e.key)
                        .process(new OrderedSamples())
                        .uid("ordered-samples");
        DataStream<Sample> clean = ordered.filter(e -> e.reject == null);
        DataStream<Sample> problems =
                input.filter(e -> e.reject != null)
                        .union(
                                guarded.filter(e -> e.reject != null),
                                ordered.filter(e -> e.reject != null));
        Mysql.write(
                problems.map(e -> Row.of(e.topic, e.partition, e.offset, e.id, e.reject))
                        .returns(Types.GENERIC(Row.class)),
                cfg,
                "dev_reject",
                "topic partition_id kafka_offset event_key reason",
                3);
        Mysql.write(
                clean.union(problems.filter(e -> "LATE".equals(e.reject)))
                        .map(Mysql::detail)
                        .returns(Types.GENERIC(Row.class)),
                cfg,
                "dev_sample",
                String.join(" ", Sample.COLUMNS),
                1);
        DataStream<Sample> clocks =
                input.filter(e -> e.heartbeat && e.reject == null)
                        .flatMap(
                                (Sample tick, Collector<Sample> out) -> {
                                    for (String site : dims.sites) {
                                        Sample pulse = new Sample();
                                        pulse.heartbeat = true;
                                        pulse.site = site;
                                        pulse.ms = tick.ms;
                                        out.collect(pulse);
                                    }
                                })
                        .returns(Sample.class);
        Mysql.write(
                clean.union(clocks)
                        .keyBy(e -> e.site)
                        .process(new IdleWindow(dims.siteMachines))
                        .returns(Types.GENERIC(Row.class))
                        .uid("dev-idle"),
                cfg,
                "dev_idle",
                "site_id win_start idle_n unknown_n as_of",
                2);
        FaultWindow.register(clean, cfg);
        env.execute("LuckyCode-DEV");
    }
}