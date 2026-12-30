package com.niit.dev;

import static org.junit.jupiter.api.Assertions.*;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;

class DeviceLogicTest {
    private static final String MACHINE = "S01-M01";
    private static final String AT = "2026-11-16 08:10:00.000";

    private static Catalog catalog() {
        Catalog dims = new Catalog();
        dims.sites.add("S01");
        dims.sites.add("S02");
        for (String site : dims.sites) {
            for (int i = 1; i <= 4; i++) {
                String machine = site + "-M0" + i;
                dims.machineSite.put(machine, site);
                dims.machineModel.put(machine, i <= 2 ? "A" : "B");
                dims.siteMachines.merge(site, 1, Integer::sum);
            }
        }
        return dims;
    }

    private static Sample decode(Map<String, Object> row, String key) throws Exception {
        List<Sample> seen = new ArrayList<>();
        new SampleDecoder(catalog())
                .deserialize(
                        new ConsumerRecord<>(
                                "samples",
                                1,
                                42,
                                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                                new ObjectMapper().writeValueAsBytes(row)),
                        new Collector<Sample>() {
                            public void collect(Sample e) {
                                seen.add(e);
                            }

                            public void close() {}
                        });
        return seen.get(0);
    }

    private static Sample decode(Map<String, Object> row) throws Exception {
        Object machine = row.get("machine_id");
        return decode(row, machine == null ? null : machine.toString());
    }

    private static Map<String, Object> payload(String machine, String state, String code, String time, String wh) {
        String site = machine.substring(0, 3);
        String model = Integer.parseInt(machine.substring(5)) <= 2 ? "A" : "B";
        Map<String, Object> row = new HashMap<>();
        row.put("sample_id", machine + "-" + time.replaceAll("[- :.]", ""));
        row.put("machine_id", machine);
        row.put("site_id", site);
        row.put("model", model);
        row.put("state", state);
        row.put("fault_code", code);
        row.put("sample_time", time);
        row.put("interval_wh", wh);
        return row;
    }

    private static Sample sample(String machine, String state, String code, String time, String wh)
            throws Exception {
        return decode(payload(machine, state, code, time, wh));
    }

    private static Sample pulse(String site, String time) {
        Sample s = new Sample();
        s.heartbeat = true;
        s.site = site;
        s.ms = Sample.parseTime(time);
        return s;
    }

    @Test
    void validSamplesAndHeartbeatDecode() throws Exception {
        Sample idle = sample(MACHINE, "IDLE", "NONE", AT, "0.06");
        assertNull(idle.reject);
        assertEquals("S01-M01-20261116081000000", idle.id);
        assertEquals(MACHINE, idle.key);
        assertEquals("IDLE", idle.state);
        assertEquals("NONE", idle.code);
        assertEquals("0.06", idle.get("interval_wh"));
        assertEquals(Sample.parseTime(AT), idle.ms);

        assertNull(sample("S01-M03", "FAULT", "MOTOR", AT, "0.18").reject);
        assertNull(sample("S01-M04", "REPAIR", "DRAIN", AT, "0.12").reject);
        assertNull(sample("S01-M02", "RUN", "NONE", AT, "4.50").reject);

        Sample tick = decode(Map.of("kind", "HEARTBEAT", "clock_time", AT));
        assertNull(tick.reject);
        assertTrue(tick.heartbeat);
        assertEquals(Sample.parseTime(AT), tick.ms);
    }

    @Test
    void malformedSamplesCannotEnterState() throws Exception {
        for (Map.Entry<String, Object> change :
                Map.<String, Object>of(
                                "sample_time",
                                "2026-02-30 08:00:00.000",
                                "state",
                                "BROKEN",
                                "fault_code",
                                "NONE",
                                "site_id",
                                "S09",
                                "machine_id",
                                "S01-M09",
                                "model",
                                "B",
                                "interval_wh",
                                "0.001")
                        .entrySet()) {
            Map<String, Object> row = payload("S01-M03", "FAULT", "MOTOR", AT, "0.18");
            if (change.getKey().equals("fault_code")) {
                // FAULT with NONE is an inconsistent code pair; the machine/site/model stay valid.
                row.put("fault_code", "NONE");
            } else if (change.getKey().equals("model")) {
                // S01-M03 is model B, so A is the mismatching value.
                row.put("model", "A");
            } else {
                row.put(change.getKey(), change.getValue());
            }
            Sample e = decode(row);
            assertNotNull(e.reject, change.getKey());
            assertEquals(42, e.offset);
        }
        Map<String, Object> negative = payload(MACHINE, "IDLE", "NONE", AT, "-1.00");
        assertEquals("DECIMAL_RANGE", decode(negative).reject);
        Map<String, Object> idleMotor = payload(MACHINE, "IDLE", "MOTOR", AT, "0.06");
        assertEquals("FAULT_CODE", decode(idleMotor).reject);

        Map<String, Object> missing = payload(MACHINE, "IDLE", "NONE", AT, "0.06");
        missing.remove("fault_code");
        assertEquals("MISSING_fault_code", decode(missing).reject);

        Map<String, Object> extra = payload(MACHINE, "IDLE", "NONE", AT, "0.06");
        extra.put("note", "x");
        assertEquals("UNKNOWN_FIELD", decode(extra).reject);

        Map<String, Object> valid = payload(MACHINE, "IDLE", "NONE", AT, "0.06");
        assertEquals("KAFKA_KEY", decode(valid, "S01-M02").reject);
    }

    @Test
    void flinkReordersSameTimeAndSeparatesReplaysConflictsAndLateEvents() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var incoming = env.addSource(new BoundaryInput());
        var guarded = incoming.keyBy(e -> e.id).process(new SampleGuard());
        var ordered =
                guarded.filter(e -> e.reject == null)
                        .keyBy(e -> e.key)
                        .process(new OrderedSamples());
        List<String> actual =
                ordered.union(guarded.filter(e -> e.reject != null))
                        .map(e -> e.reject == null ? e.id + "/" + Sample.stamp(e.ms) : e.reject)
                        .executeAndCollect(20);
        assertEquals(
                List.of(
                        "ID_CONFLICT",
                        "LATE",
                        "s-a/2026-11-16 08:00:00.000",
                        "s-b/2026-11-16 08:00:00.000",
                        "s-c/2026-11-16 08:00:30.000"),
                actual.stream().sorted().collect(Collectors.toList()));
    }

    @Test
    void orderedSamplesEmitByEventTimeThenOffset() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        Sample a = sample(MACHINE, "IDLE", "NONE", "2026-11-16 08:00:00.000", "0.06");
        a.id = "s-a";
        a.offset = 43;
        Sample b = sample(MACHINE, "RUN", "NONE", "2026-11-16 08:00:00.000", "0.30");
        b.id = "s-b";
        b.offset = 42;
        Sample c = sample(MACHINE, "IDLE", "NONE", "2026-11-16 08:00:30.000", "0.06");
        c.id = "s-c";
        c.offset = 44;
        var input =
                env.fromCollection(List.of(a, b, c))
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<Sample>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        List<String> ids =
                input.keyBy(e -> e.key)
                        .process(new OrderedSamples())
                        .map(e -> e.id)
                        .executeAndCollect(10);
        assertEquals(List.of("s-b", "s-a", "s-c"), ids);
    }

    @Test
    void idleWindowUsesLastSampleAndFillsMissingMachinesAndEmptyWindows() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Sample> events = new ArrayList<>();
        events.add(pulse("S01", "2026-11-16 08:00:00.000"));
        events.add(sample("S01-M01", "IDLE", "NONE", "2026-11-16 08:00:00.000", "0.06"));
        events.add(sample("S01-M02", "IDLE", "NONE", "2026-11-16 08:00:00.000", "0.06"));
        events.add(sample("S01-M03", "FAULT", "MOTOR", "2026-11-16 08:00:00.000", "0.18"));
        events.add(pulse("S01", "2026-11-16 08:01:00.000"));
        events.add(sample("S01-M01", "IDLE", "NONE", "2026-11-16 08:01:00.000", "0.06"));
        events.add(sample("S01-M02", "IDLE", "NONE", "2026-11-16 08:01:00.000", "0.06"));
        events.add(sample("S01-M03", "RUN", "NONE", "2026-11-16 08:01:00.000", "4.50"));
        events.add(sample("S01-M04", "IDLE", "NONE", "2026-11-16 08:01:00.000", "0.06"));
        events.add(sample("S01-M01", "RUN", "NONE", "2026-11-16 08:01:30.000", "4.50"));
        events.add(pulse("S01", "2026-11-16 08:02:00.000"));
        events.add(pulse("S01", "2026-11-16 08:03:00.000"));

        var input =
                env.fromCollection(events)
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<Sample>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        List<Row> rows =
                input.keyBy(e -> e.site)
                        .process(new IdleWindow(Map.of("S01", 4)))
                        .returns(Types.GENERIC(Row.class))
                        .executeAndCollect(20);
        Map<String, Row> byWindow = new HashMap<>();
        for (Row r : rows) byWindow.put((String) r.getField(1), r);
        assertEquals(3, byWindow.size());
        assertEquals(2, byWindow.get("2026-11-16 08:00:00.000").getField(2));
        assertEquals(1, byWindow.get("2026-11-16 08:00:00.000").getField(3));
        assertEquals("2026-11-16 08:01:00.000", byWindow.get("2026-11-16 08:00:00.000").getField(4));
        // Last sample wins: M01 turned RUN at 08:01:30, leaving M02 and M04 idle.
        assertEquals(2, byWindow.get("2026-11-16 08:01:00.000").getField(2));
        assertEquals(0, byWindow.get("2026-11-16 08:01:00.000").getField(3));
        assertEquals("2026-11-16 08:02:00.000", byWindow.get("2026-11-16 08:01:00.000").getField(4));
        // No sample at all in 08:02: the site clock still emits the window with all machines unknown.
        assertEquals(0, byWindow.get("2026-11-16 08:02:00.000").getField(2));
        assertEquals(4, byWindow.get("2026-11-16 08:02:00.000").getField(3));
    }

    @Test
    void faultWindowMergesSameMachineAndCodeWithinFiveMinutes() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Sample> events =
                List.of(
                        sample("S01-M03", "FAULT", "MOTOR", "2026-11-16 08:00:00.000", "0.18"),
                        sample("S01-M03", "FAULT", "MOTOR", "2026-11-16 08:00:30.000", "0.18"),
                        sample("S01-M03", "FAULT", "MOTOR", "2026-11-16 08:01:00.000", "0.18"),
                        sample("S01-M03", "REPAIR", "MOTOR", "2026-11-16 08:01:30.000", "0.12"),
                        sample("S01-M03", "FAULT", "DRAIN", "2026-11-16 08:04:30.000", "0.18"),
                        sample("S01-M03", "IDLE", "NONE", "2026-11-16 08:05:00.000", "0.06"),
                        sample("S01-M03", "FAULT", "MOTOR", "2026-11-16 08:05:30.000", "0.18"));
        var input =
                env.fromCollection(events)
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<Sample>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        List<Row> rows = FaultWindow.calculate(input).executeAndCollect(20);
        rows.sort(Comparator.comparing((Row r) -> (String) r.getField(3)).thenComparing(r -> (String) r.getField(2)));
        assertEquals(3, rows.size());
        Row first = rows.get(0);
        assertEquals("S01", first.getField(0));
        assertEquals("S01-M03", first.getField(1));
        assertEquals("DRAIN", first.getField(2));
        assertEquals("2026-11-16 08:00:00.000", first.getField(3));
        assertEquals(1L, first.getField(4));
        assertEquals("2026-11-16 08:04:30.000", first.getField(5));
        assertEquals("2026-11-16 08:04:30.000", first.getField(6));
        assertEquals("2026-11-16 08:05:00.000", first.getField(7));

        Row second = rows.get(1);
        assertEquals("MOTOR", second.getField(2));
        assertEquals("2026-11-16 08:00:00.000", second.getField(3));
        assertEquals(3L, second.getField(4));
        assertEquals("2026-11-16 08:00:00.000", second.getField(5));
        assertEquals("2026-11-16 08:01:00.000", second.getField(6));
        assertEquals("2026-11-16 08:05:00.000", second.getField(7));

        Row third = rows.get(2);
        assertEquals("MOTOR", third.getField(2));
        assertEquals("2026-11-16 08:05:00.000", third.getField(3));
        assertEquals(1L, third.getField(4));
        assertEquals("2026-11-16 08:05:30.000", third.getField(5));
        assertEquals("2026-11-16 08:10:00.000", third.getField(7));
    }

    private static class BoundaryInput implements SourceFunction<Sample> {
        public void run(SourceContext<Sample> c) throws Exception {
            Sample a = sample(MACHINE, "IDLE", "NONE", "2026-11-16 08:00:00.000", "0.06");
            a.id = "s-a";
            a.offset = 43;
            Sample b = sample(MACHINE, "RUN", "NONE", "2026-11-16 08:00:00.000", "0.30");
            b.id = "s-b";
            b.offset = 42;
            c.collectWithTimestamp(a, a.ms);
            c.collectWithTimestamp(b, b.ms);
            Sample c1 = sample(MACHINE, "IDLE", "NONE", "2026-11-16 08:00:30.000", "0.06");
            c1.id = "s-c";
            c1.offset = 44;
            c.collectWithTimestamp(c1, c1.ms);
            Sample replay = sample(MACHINE, "RUN", "NONE", "2026-11-16 08:00:00.000", "0.30");
            replay.id = "s-b";
            replay.offset = 45;
            c.collectWithTimestamp(replay, replay.ms);
            Map<String, Object> changed = payload(MACHINE, "RUN", "NONE", "2026-11-16 08:00:00.000", "0.31");
            Sample conflict = decode(changed);
            conflict.id = "s-b";
            conflict.offset = 46;
            c.collectWithTimestamp(conflict, conflict.ms);
            c.emitWatermark(new Watermark(Sample.parseTime("2026-11-16 08:01:30.000")));
            Sample late = sample(MACHINE, "IDLE", "NONE", "2026-11-16 08:00:10.000", "0.06");
            late.id = "s-late";
            late.offset = 47;
            c.collectWithTimestamp(late, late.ms);
        }

        public void cancel() {}
    }
}