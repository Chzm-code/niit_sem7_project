package com.niit.ord;

import static org.junit.jupiter.api.Assertions.*;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;

class OrderLogicTest {
    private static final String ORDER = "O20261116-00001";
    private static final String AT = "2026-11-16 08:10:00.000";

    private static Event decode(Map<String, Object> input) throws Exception {
        Catalog dims = new Catalog();
        dims.sites.add("S01");
        dims.machineSite.put("S01-M01", "S01");
        List<Event> seen = new ArrayList<>();
        new EventDecoder(dims)
                .deserialize(
                        new ConsumerRecord<>(
                                "orders",
                                1,
                                42,
                                ORDER.getBytes(StandardCharsets.UTF_8),
                                new ObjectMapper().writeValueAsBytes(input)),
                        new Collector<Event>() {
                            public void collect(Event e) {
                                seen.add(e);
                            }

                            public void close() {}
                        });
        return seen.get(0);
    }

    private static Map<String, Object> payload(String action) {
        Map<String, Object> row = new HashMap<>();
        row.put("event_id", ORDER + "-" + action);
        row.put("order_id", ORDER);
        row.put("site_id", "S01");
        row.put("machine_id", Set.of("STARTED", "COMPLETED").contains(action) ? "S01-M01" : null);
        row.put("event_type", action);
        row.put("program", "QUICK");
        row.put("event_time", AT);
        row.put("queued_at", AT);
        row.put("paid_amount", action.equals("COMPLETED") ? "3.00" : "0.00");
        return row;
    }

    @Test
    void lifecycleAndQueueDeltas() throws Exception {
        Event q = decode(payload("QUEUED")),
                s = decode(payload("STARTED")),
                f = decode(payload("COMPLETED")),
                c = decode(payload("CANCELLED"));
        for (Event e : List.of(q, s, f, c)) assertNull(e.reject);
        OrderLifecycle.apply(null, q);
        OrderLifecycle.apply(q, s);
        OrderLifecycle.apply(s, f);
        OrderLifecycle.apply(q, c);
        assertArrayEquals(
                new long[] {1, -1, 0, -1}, new long[] {q.delta, s.delta, f.delta, c.delta});
        assertThrows(IllegalArgumentException.class, () -> OrderLifecycle.apply(null, s));
        assertThrows(IllegalArgumentException.class, () -> OrderLifecycle.apply(q, f));
        assertThrows(IllegalArgumentException.class, () -> OrderLifecycle.apply(c, s));
        s.fields.put("program", "DEEP");
        assertThrows(IllegalArgumentException.class, () -> OrderLifecycle.apply(q, s));
    }

    @Test
    void malformedEventsCannotAdvanceBusinessState() throws Exception {
        for (Map.Entry<String, Object> change :
                Map.<String, Object>of(
                                "event_time",
                                "2026-02-30 08:00:00.000",
                                "program",
                                "OTHER",
                                "site_id",
                                "S09",
                                "paid_amount",
                                "0.001",
                                "machine_id",
                                "S01-M09",
                                "order_id",
                                "bad")
                        .entrySet()) {
            Map<String, Object> row = payload("QUEUED");
            row.put(change.getKey(), change.getValue());
            Event e = decode(row);
            assertNotNull(e.reject, change.getKey());
            assertEquals(42, e.offset);
        }
        Map<String, Object> missing = payload("STARTED");
        missing.remove("queued_at");
        assertEquals("MISSING_queued_at", decode(missing).reject);
        assertTrue(decode(Map.of("kind", "HEARTBEAT", "clock_time", AT)).heartbeat);
    }

    @Test
    void flinkReordersSameTimeAndSeparatesReplaysConflictsAndLateEvents() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var incoming = env.addSource(new BoundaryInput());
        var guarded = incoming.keyBy(e -> e.id).process(new EventGuard());
        var ordered =
                guarded.filter(e -> e.reject == null)
                        .keyBy(e -> e.key)
                        .process(new OrderedEvents());
        List<String> actual =
                ordered.union(guarded.filter(e -> e.reject != null))
                        .map(e -> e.reject == null ? e.action + "/" + e.delta : e.reject)
                        .executeAndCollect(20);
        assertEquals(
                List.of("COMPLETED/0", "ID_CONFLICT", "LATE", "QUEUED/1", "STARTED/-1"),
                actual.stream().sorted().collect(Collectors.toList()));
    }

    @Test
    void twoAndSixMinuteWaitsShareOneWindowAndBoundaryStartsTheNext() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Event> events = new ArrayList<>();
        for (String[] times :
                new String[][] {{"08:00", "08:02"}, {"07:58", "08:04"}, {"08:05", "08:05"}}) {
            Map<String, Object> data = payload("STARTED");
            data.put("queued_at", "2026-11-16 " + times[0] + ":00.000");
            data.put("event_time", "2026-11-16 " + times[1] + ":00.000");
            events.add(decode(data));
        }
        var input =
                env.fromCollection(events)
                        .assignTimestampsAndWatermarks(
                                org.apache.flink.api.common.eventtime.WatermarkStrategy
                                        .<Event>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        var windows = WaitWindow.calculate(input).executeAndCollect(10);
        windows.sort(Comparator.comparing(r -> (String) r.getField(1)));
        assertEquals(2, windows.size());
        assertEquals("2026-11-16 08:00:00.000", windows.get(0).getField(1));
        assertEquals(new java.math.BigDecimal("4.0000"), windows.get(0).getField(2));
        assertEquals(2L, windows.get(0).getField(3));
        assertEquals("2026-11-16 08:05:00.000", windows.get(0).getField(4));
        assertEquals(1L, windows.get(1).getField(3));
    }

    @Test
    void queueStartsAtZeroAndThreeArrivalsMinusStartAndCancellationLeaveOne() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Event> changes = new ArrayList<>();
        Event tick = new Event();
        tick.site = "S01";
        tick.ms = Event.parseTime(AT);
        tick.heartbeat = true;
        changes.add(tick);
        for (long delta : new long[] {1, 1, 1, -1, -1}) {
            Event event = new Event();
            event.site = tick.site;
            event.ms = tick.ms + changes.size();
            event.delta = delta;
            changes.add(event);
        }
        changes.add(tick);
        var states =
                env.fromCollection(changes)
                        .keyBy(e -> e.site)
                        .process(new SiteCount())
                        .returns(
                                org.apache.flink.api.common.typeinfo.Types.GENERIC(
                                        org.apache.flink.types.Row.class))
                        .executeAndCollect(10);
        assertEquals(
                List.of(0L, 1L, 2L, 3L, 2L, 1L),
                states.stream().map(r -> r.getField(1)).collect(Collectors.toList()));
    }

    private static class BoundaryInput implements SourceFunction<Event> {
        public void run(SourceContext<Event> c) throws Exception {
            Event q = decode(payload("QUEUED")),
                    s = decode(payload("STARTED")),
                    f = decode(payload("COMPLETED"));
            c.collectWithTimestamp(f, f.ms);
            c.collectWithTimestamp(s, s.ms);
            c.collectWithTimestamp(q, q.ms);
            Event replay = decode(payload("QUEUED"));
            c.collectWithTimestamp(replay, replay.ms);
            Map<String, Object> changed = payload("QUEUED");
            changed.put("program", "DEEP");
            Event conflict = decode(changed);
            c.collectWithTimestamp(conflict, conflict.ms);
            c.emitWatermark(new Watermark(q.ms + 1000));
            Event late = decode(payload("CANCELLED"));
            c.collectWithTimestamp(late, late.ms);
        }

        public void cancel() {}
    }
}
