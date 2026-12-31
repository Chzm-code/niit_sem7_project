package com.niit.cln;

import static org.junit.jupiter.api.Assertions.*;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Collectors;

class CleaningLogicTest {
    private static final String TICKET = "C20261116-001";
    private static final String AT = "2026-11-16 09:00:00.000";
    private static final String DUE = "2026-11-16 09:02:00.000";
    private static final ObjectMapper JSON = new ObjectMapper();

    private static Catalog sampleCatalog() {
        Catalog dims = new Catalog();
        dims.sites.add("S01");
        dims.sites.add("S02");
        return dims;
    }

    private static Event decode(Map<String, Object> input) throws Exception {
        String key = input.get("ticket_id") == null ? TICKET : String.valueOf(input.get("ticket_id"));
        return decodeWithKey(input, key);
    }

    private static Event decodeWithKey(Map<String, Object> input, String key) throws Exception {
        List<Event> seen = new ArrayList<>();
        new EventDecoder(sampleCatalog())
                .deserialize(
                        new ConsumerRecord<>(
                                "laundry_clean_events",
                                1,
                                42,
                                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                                JSON.writeValueAsBytes(input)),
                        new Collector<Event>() {
                            public void collect(Event e) {
                                seen.add(e);
                            }

                            public void close() {}
                        });
        return seen.get(0);
    }

    private static Map<String, Object> payload(
            String ticket, int cycle, String action, String inspection, String at, String due) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("event_id", ticket + "-" + cycle + "-" + action);
        row.put("ticket_id", ticket);
        row.put("site_id", "S01");
        row.put("zone", "FLOOR");
        row.put("task_type", "MOP");
        row.put("source", "ROUTINE");
        row.put("priority", "NORMAL");
        row.put("action", action);
        row.put("inspection", inspection);
        row.put("event_time", at);
        row.put("due_at", due);
        return row;
    }

    @Test
    void lifecycleAndReworkPendingDeltas() throws Exception {
        Event create = decode(payload(TICKET, 0, "CREATE", null, "2026-11-16 08:30:00.000", "2026-11-16 09:10:00.000"));
        Event claim1 = decode(payload(TICKET, 1, "CLAIM", null, "2026-11-16 08:38:00.000", "2026-11-16 09:10:00.000"));
        Event finish1 = decode(payload(TICKET, 1, "FINISH", null, "2026-11-16 08:56:00.000", "2026-11-16 09:10:00.000"));
        Event fail1 = decode(payload(TICKET, 1, "INSPECT", "FAIL", "2026-11-16 08:58:00.000", "2026-11-16 09:10:00.000"));
        Event claim2 = decode(payload(TICKET, 2, "CLAIM", null, "2026-11-16 09:00:00.000", "2026-11-16 09:10:00.000"));
        Event finish2 = decode(payload(TICKET, 2, "FINISH", null, "2026-11-16 09:12:00.000", "2026-11-16 09:10:00.000"));
        Event pass2 = decode(payload(TICKET, 2, "INSPECT", "PASS", "2026-11-16 09:15:00.000", "2026-11-16 09:10:00.000"));
        for (Event e : List.of(create, claim1, finish1, fail1, claim2, finish2, pass2))
            assertNull(e.reject);

        TicketLifecycle.apply(null, create);
        TicketLifecycle.apply(create, claim1);
        TicketLifecycle.apply(claim1, finish1);
        TicketLifecycle.apply(finish1, fail1);
        TicketLifecycle.apply(fail1, claim2);
        TicketLifecycle.apply(claim2, finish2);
        TicketLifecycle.apply(finish2, pass2);

        assertArrayEquals(
                new long[] {1, -1, 0, 1, -1, 0, 0},
                new long[] {
                    create.delta,
                    claim1.delta,
                    finish1.delta,
                    fail1.delta,
                    claim2.delta,
                    finish2.delta,
                    pass2.delta
                });

        assertThrows(IllegalArgumentException.class, () -> TicketLifecycle.apply(null, claim1));
        assertThrows(IllegalArgumentException.class, () -> TicketLifecycle.apply(create, finish1));
        assertThrows(IllegalArgumentException.class, () -> TicketLifecycle.apply(pass2, claim2));
        claim1.fields.put("zone", "DESK");
        assertThrows(IllegalArgumentException.class, () -> TicketLifecycle.apply(create, claim1));
    }

    @Test
    void malformedEventsAreRejectedWithDiagnostics() throws Exception {
        for (Map.Entry<String, Object> change :
                Map.<String, Object>of(
                                "event_time", "2026-02-30 08:00:00.000",
                                "site_id", "S09",
                                "zone", "ROOF",
                                "task_type", "WASH",
                                "source", "OTHER",
                                "priority", "URGENT",
                                "action", "CLOSE",
                                "inspection", "PASS",
                                "due_at", "2026-11-16 08:59:00.000")
                        .entrySet()) {
            Map<String, Object> row = payload(TICKET, 0, "CREATE", null, AT, DUE);
            row.put(change.getKey(), change.getValue());
            Event e = decode(row);
            assertNotNull(e.reject, change.getKey());
            assertEquals(42, e.offset);
        }

        Map<String, Object> inspectMissing = payload(TICKET, 1, "INSPECT", null, AT, DUE);
        assertEquals("INVALID_inspection", decode(inspectMissing).reject);

        Map<String, Object> missingDue = payload(TICKET, 0, "CREATE", null, AT, DUE);
        missingDue.remove("due_at");
        assertEquals("MISSING_due_at", decode(missingDue).reject);

        Map<String, Object> extraField = payload(TICKET, 0, "CREATE", null, AT, DUE);
        extraField.put("extra", "x");
        assertEquals("UNKNOWN_FIELD", decode(extraField).reject);

        Event badKey = decodeWithKey(payload(TICKET, 0, "CREATE", null, AT, DUE), "WRONG-KEY");
        assertEquals("KAFKA_KEY", badKey.reject);

        Event hb = decodeWithKey(Map.of("kind", "HEARTBEAT", "clock_time", AT), null);
        assertTrue(hb.heartbeat);
        assertNull(hb.reject);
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
                List.of("CLAIM/-1", "CREATE/1", "FINISH/0", "ID_CONFLICT", "LATE"),
                actual.stream().sorted().collect(Collectors.toList()));
    }

    @Test
    void lateWindowDeduplicatesSameTicketAndExcludesOnTimeFinishes() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Event> events =
                List.of(
                        // On time (exact due_at) -> excluded
                        decode(payload("C20261116-001", 1, "FINISH", null, "2026-11-16 09:02:00.000", "2026-11-16 09:02:00.000")),
                        // Late ticket 002 in [09:00, 09:05) (D04 example: due 09:02, finish 09:04)
                        decode(payload("C20261116-002", 1, "FINISH", null, "2026-11-16 09:04:00.000", "2026-11-16 09:02:00.000")),
                        // Same ticket 002 finishing late again in the same 5-min window -> deduplicated to 1
                        decode(payload("C20261116-002", 2, "FINISH", null, "2026-11-16 09:04:30.000", "2026-11-16 09:02:00.000")),
                        // Distinct late ticket 003 in [09:00, 09:05) -> window total = 2
                        decode(payload("C20261116-003", 1, "FINISH", null, "2026-11-16 09:04:59.000", "2026-11-16 09:00:00.000")),
                        // Late ticket 004 at exact boundary 09:05:00.000 -> next window [09:05, 09:10), total = 1
                        decode(payload("C20261116-004", 1, "FINISH", null, "2026-11-16 09:05:00.000", "2026-11-16 09:01:00.000")));

        var input =
                env.fromCollection(events)
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<Event>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        var windows = LateWindow.calculate(input).executeAndCollect(10);
        windows.sort(Comparator.comparing(r -> (String) r.getField(1)));
        assertEquals(2, windows.size());
        assertEquals("S01", windows.get(0).getField(0));
        assertEquals("2026-11-16 09:00:00.000", windows.get(0).getField(1));
        assertEquals(2L, windows.get(0).getField(2));
        assertEquals("2026-11-16 09:05:00.000", windows.get(0).getField(3));
        assertEquals("2026-11-16 09:05:00.000", windows.get(1).getField(1));
        assertEquals(1L, windows.get(1).getField(2));
        assertEquals("2026-11-16 09:10:00.000", windows.get(1).getField(3));
    }

    @Test
    void sitePendingStartsAtZeroAndTracksCreateClaimAndRework() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Event> changes = new ArrayList<>();
        Event tick = new Event();
        tick.site = "S01";
        tick.ms = Event.parseTime(AT);
        tick.heartbeat = true;
        changes.add(tick);
        // 2 creates (+1, +1), 1 claim (-1), 1 inspect fail (+1), 1 rework claim (-1)
        for (long delta : new long[] {1, 1, -1, 1, -1}) {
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
                        .returns(Types.GENERIC(Row.class))
                        .executeAndCollect(10);
        assertEquals(
                List.of(0L, 1L, 2L, 1L, 2L, 1L),
                states.stream().map(r -> r.getField(1)).collect(Collectors.toList()));
    }

    @Test
    void fullSevenDayCsvReconcilesPendingAndLateWindows() throws Exception {
        Path csvPath = Path.of("..", "..", "data", "cln", "cln_event.csv");
        assertTrue(Files.exists(csvPath), "Expected baseline CSV at " + csvPath.toAbsolutePath());
        List<String> lines = Files.readAllLines(csvPath, StandardCharsets.UTF_8);
        String[] header = lines.get(0).split(",", -1);
        assertArrayEquals(Event.COLUMNS, header);

        List<Event> decoded = new ArrayList<>();
        for (int i = 1; i < lines.size(); i++) {
            String[] parts = lines.get(i).split(",", -1);
            Map<String, Object> row = new LinkedHashMap<>();
            for (int c = 0; c < header.length; c++) {
                String v = parts[c];
                row.put(header[c], "inspection".equals(header[c]) && v.isEmpty() ? null : v);
            }
            Event e = decode(row);
            assertNull(e.reject, "Unexpected reject at CSV line " + (i + 1) + ": " + e.reject);
            decoded.add(e);
        }
        assertEquals(753, decoded.size());

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var stream =
                env.fromCollection(decoded)
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<Event>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        var guarded = stream.keyBy(e -> e.id).process(new EventGuard());
        var ordered =
                guarded.filter(e -> e.reject == null)
                        .keyBy(e -> e.key)
                        .process(new OrderedEvents());
        List<Event> clean = ordered.executeAndCollect(1000);
        assertEquals(753, clean.size());
        assertTrue(clean.stream().allMatch(e -> e.reject == null));

        // Verify CLN-01 final pending count = 0 for both S01 and S02
        Map<String, Long> finalPending =
                clean.stream()
                        .collect(Collectors.groupingBy(e -> e.site, Collectors.summingLong(e -> e.delta)));
        assertEquals(0L, finalPending.get("S01"));
        assertEquals(0L, finalPending.get("S02"));

        // Verify CLN-02 late windows match Python ground truth (S01: 44, S02: 40)
        StreamExecutionEnvironment env2 = StreamExecutionEnvironment.getExecutionEnvironment();
        env2.setParallelism(1);
        var cleanStream =
                env2.fromCollection(clean)
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<Event>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        List<Row> lateRows = LateWindow.calculate(cleanStream).executeAndCollect(200);
        Map<Object, Long> lateSumBySite =
                lateRows.stream()
                        .collect(
                                Collectors.groupingBy(
                                        r -> r.getField(0),
                                        Collectors.summingLong(r -> (Long) r.getField(2))));
        assertEquals(44L, lateSumBySite.get("S01"));
        assertEquals(40L, lateSumBySite.get("S02"));
    }

    private static class BoundaryInput implements SourceFunction<Event> {
        public void run(SourceContext<Event> c) throws Exception {
            Event cr = decode(payload(TICKET, 0, "CREATE", null, AT, DUE));
            Event cl = decode(payload(TICKET, 1, "CLAIM", null, AT, DUE));
            Event fi = decode(payload(TICKET, 1, "FINISH", null, AT, DUE));
            c.collectWithTimestamp(fi, fi.ms);
            c.collectWithTimestamp(cl, cl.ms);
            c.collectWithTimestamp(cr, cr.ms);
            Event replay = decode(payload(TICKET, 0, "CREATE", null, AT, DUE));
            c.collectWithTimestamp(replay, replay.ms);
            Map<String, Object> changed = payload(TICKET, 0, "CREATE", null, AT, DUE);
            changed.put("zone", "DESK");
            Event conflict = decode(changed);
            c.collectWithTimestamp(conflict, conflict.ms);
            c.emitWatermark(new Watermark(cr.ms + 1000));
            Event late = decode(payload(TICKET, 1, "INSPECT", "PASS", AT, DUE));
            c.collectWithTimestamp(late, late.ms);
        }

        public void cancel() {}
    }
}
