package com.niit.inv;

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

class InventoryLogicTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    private static Catalog sampleCatalog() {
        Catalog dims = new Catalog();
        dims.sites.add("S01");
        dims.sites.add("S02");
        dims.skuBurstLimit.put("DET", 5);
        dims.skuBurstLimit.put("BAG", 8);
        dims.skuBurstLimit.put("PAD", 10);
        return dims;
    }

    private static Event decode(Map<String, Object> input) throws Exception {
        String key = input.get("site_id") + ":" + input.get("sku");
        return decodeWithKey(input, key);
    }

    private static Event decodeWithKey(Map<String, Object> input, String key) throws Exception {
        List<Event> seen = new ArrayList<>();
        new EventDecoder(sampleCatalog())
                .deserialize(
                        new ConsumerRecord<>(
                                "laundry_stock_txns",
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
            String txnId, String site, String sku, String kind, String at, int qty, String cost) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("txn_id", txnId);
        row.put("site_id", site);
        row.put("sku", sku);
        row.put("kind", kind);
        row.put("event_time", at);
        row.put("qty_delta", qty);
        row.put("unit_cost", cost);
        return row;
    }

    @Test
    void ledgerLifecycleEnforcesOpenMonotonicTimeAndNonNegativeBalance() throws Exception {
        Event open = decode(payload("T1", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 10, "2.00"));
        Event use = decode(payload("T2", "S01", "DET", "USE", "2026-11-16 08:15:00.000", -3, "2.00"));
        Event rec = decode(payload("T3", "S01", "DET", "RECEIPT", "2026-11-16 09:00:00.000", 5, "2.00"));
        Event loss = decode(payload("T4", "S01", "DET", "LOSS", "2026-11-16 10:00:00.000", -2, "2.00"));
        Event adj = decode(payload("T5", "S01", "DET", "ADJUST", "2026-11-16 11:00:00.000", -1, "2.00"));
        for (Event e : List.of(open, use, rec, loss, adj)) assertNull(e.reject);

        LedgerLifecycle.apply(null, open);
        LedgerLifecycle.apply(open, use);
        LedgerLifecycle.apply(use, rec);
        LedgerLifecycle.apply(rec, loss);
        LedgerLifecycle.apply(loss, adj);
        assertArrayEquals(
                new long[] {10, 7, 12, 10, 9},
                new long[] {open.balance, use.balance, rec.balance, loss.balance, adj.balance});

        assertThrows(IllegalArgumentException.class, () -> LedgerLifecycle.apply(null, use));
        assertThrows(IllegalArgumentException.class, () -> LedgerLifecycle.apply(open, open));
        Event overdraw = decode(payload("T6", "S01", "DET", "USE", "2026-11-16 12:00:00.000", -10, "2.00"));
        assertThrows(IllegalArgumentException.class, () -> LedgerLifecycle.apply(adj, overdraw));
        Event sameTime = decode(payload("T7", "S01", "DET", "USE", "2026-11-16 11:00:00.000", -1, "2.00"));
        assertThrows(IllegalArgumentException.class, () -> LedgerLifecycle.apply(adj, sameTime));
    }

    @Test
    void malformedTransactionsAreRejectedWithDiagnostics() throws Exception {
        for (Map.Entry<String, Object> change :
                Map.<String, Object>of(
                                "event_time", "2026-02-30 08:00:00.000",
                                "site_id", "S09",
                                "sku", "SOAP",
                                "kind", "SHIP",
                                "qty_delta", -1,
                                "unit_cost", "2.001")
                        .entrySet()) {
            Map<String, Object> row = payload("T1", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 6, "2.00");
            row.put(change.getKey(), change.getValue());
            Event e = decode(row);
            assertNotNull(e.reject, change.getKey());
            assertEquals(42, e.offset);
        }

        assertEquals(
                "INVALID_QTY_SIGN",
                decode(payload("T2", "S01", "DET", "USE", "2026-11-16 08:15:00.000", 2, "2.00")).reject);
        assertEquals(
                "INVALID_QTY_SIGN",
                decode(payload("T3", "S01", "DET", "ADJUST", "2026-11-16 08:15:00.000", 0, "2.00")).reject);
        assertEquals(
                "INVALID_QTY_SIGN",
                decode(payload("T4", "S01", "DET", "RECEIPT", "2026-11-16 08:15:00.000", 0, "2.00")).reject);

        Map<String, Object> badQty = payload("T5", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 6, "2.00");
        badQty.put("qty_delta", "1.5");
        assertEquals("INVALID_qty_delta", decode(badQty).reject);

        Map<String, Object> missing = payload("T6", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 6, "2.00");
        missing.remove("unit_cost");
        assertEquals("MISSING_unit_cost", decode(missing).reject);

        Map<String, Object> extra = payload("T7", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 6, "2.00");
        extra.put("extra", 1);
        assertEquals("UNKNOWN_FIELD", decode(extra).reject);

        Event badKey = decodeWithKey(payload("T8", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 6, "2.00"), "S01:BAG");
        assertEquals("KAFKA_KEY", badKey.reject);

        Event hb = decodeWithKey(Map.of("kind", "HEARTBEAT", "clock_time", "2026-11-16 08:00:00.000"), null);
        assertTrue(hb.heartbeat);
        assertNull(hb.reject);
    }

    @Test
    void flinkReordersOutOfOrderAndSeparatesReplaysConflictsAndLateEvents() throws Exception {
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
                        .map(e -> e.reject == null ? e.action + "/" + e.balance : e.reject)
                        .executeAndCollect(20);
        assertEquals(
                List.of("ID_CONFLICT", "LATE", "OPEN/10", "USE/7"),
                actual.stream().sorted().collect(Collectors.toList()));
    }

    @Test
    void burstWindowTriggersStrictlyAboveLimitAndSeparatesWindows() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        Catalog dims = sampleCatalog();
        List<Event> events =
                List.of(
                        // [08:15, 08:20) DET sum = 2 + 4 = 6 > 5 -> alert
                        decode(payload("U1", "S01", "DET", "USE", "2026-11-16 08:15:10.000", -2, "2.00")),
                        decode(payload("U2", "S01", "DET", "USE", "2026-11-16 08:16:10.000", -4, "2.00")),
                        // [08:20, 08:25) DET sum = 5 == 5 -> NOT strictly greater, excluded
                        decode(payload("U3", "S01", "DET", "USE", "2026-11-16 08:20:00.000", -5, "2.00")),
                        // [08:25, 08:30) BAG sum = 9 > 8 -> alert
                        decode(payload("U4", "S01", "BAG", "USE", "2026-11-16 08:26:00.000", -9, "1.50")));

        var input =
                env.fromCollection(events)
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<Event>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        var alerts = BurstWindow.calculate(input, dims).executeAndCollect(10);
        alerts.sort(Comparator.comparing(r -> (String) r.getField(2)));
        assertEquals(2, alerts.size());
        assertEquals("S01", alerts.get(0).getField(0));
        assertEquals("DET", alerts.get(0).getField(1));
        assertEquals("2026-11-16 08:15:00.000", alerts.get(0).getField(2));
        assertEquals(6L, alerts.get(0).getField(3));
        assertEquals("2026-11-16 08:20:00.000", alerts.get(0).getField(4));
        assertEquals("BAG", alerts.get(1).getField(1));
        assertEquals(9L, alerts.get(1).getField(3));
    }

    @Test
    void balanceTrackerAccumulatesSignedDeltas() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Event> events =
                List.of(
                        decode(payload("B1", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 10, "2.00")),
                        decode(payload("B2", "S01", "DET", "USE", "2026-11-16 08:15:00.000", -3, "2.00")),
                        decode(payload("B3", "S01", "DET", "RECEIPT", "2026-11-16 09:00:00.000", 5, "2.00")));
        var states =
                env.fromCollection(events)
                        .keyBy(e -> e.key)
                        .process(new BalanceTracker())
                        .returns(Types.GENERIC(Row.class))
                        .executeAndCollect(10);
        assertEquals(
                List.of(10L, 7L, 12L),
                states.stream().map(r -> r.getField(2)).collect(Collectors.toList()));
    }

    @Test
    void fullSevenDayCsvReconcilesBalancesAndBurstAlerts() throws Exception {
        Path csvPath = Path.of("..", "..", "data", "inv", "inv_txn.csv");
        assertTrue(Files.exists(csvPath), "Expected baseline CSV at " + csvPath.toAbsolutePath());
        List<String> lines = Files.readAllLines(csvPath, StandardCharsets.UTF_8);
        String[] header = lines.get(0).split(",", -1);
        assertArrayEquals(Event.COLUMNS, header);

        List<Event> decoded = new ArrayList<>();
        for (int i = 1; i < lines.size(); i++) {
            String[] parts = lines.get(i).split(",", -1);
            Map<String, Object> row = new LinkedHashMap<>();
            for (int c = 0; c < header.length; c++) {
                row.put(header[c], "qty_delta".equals(header[c]) ? Integer.parseInt(parts[c]) : parts[c]);
            }
            Event e = decode(row);
            assertNull(e.reject, "Unexpected reject at CSV line " + (i + 1) + ": " + e.reject);
            decoded.add(e);
        }
        assertEquals(342, decoded.size());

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
        List<Event> clean = ordered.executeAndCollect(500);
        assertEquals(342, clean.size());
        assertTrue(clean.stream().allMatch(e -> e.reject == null));

        // Verify INV-01 final balances match Python baseline
        Map<String, Long> finalBal =
                clean.stream()
                        .collect(Collectors.groupingBy(e -> e.key, Collectors.summingLong(e -> e.qtyDelta)));
        assertEquals(14L, finalBal.get("S01:BAG"));
        assertEquals(12L, finalBal.get("S01:DET"));
        assertEquals(67L, finalBal.get("S01:PAD"));
        assertEquals(25L, finalBal.get("S02:BAG"));
        assertEquals(13L, finalBal.get("S02:DET"));
        assertEquals(69L, finalBal.get("S02:PAD"));

        // Verify INV-02 burst alerts match Python baseline (S01: 21, S02: 21)
        StreamExecutionEnvironment env2 = StreamExecutionEnvironment.getExecutionEnvironment();
        env2.setParallelism(1);
        var cleanStream =
                env2.fromCollection(clean)
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<Event>forMonotonousTimestamps()
                                        .withTimestampAssigner((e, t) -> e.ms));
        List<Row> bursts = BurstWindow.calculate(cleanStream, sampleCatalog()).executeAndCollect(100);
        Map<Object, Long> countBySite =
                bursts.stream().collect(Collectors.groupingBy(r -> r.getField(0), Collectors.counting()));
        assertEquals(21L, countBySite.get("S01"));
        assertEquals(21L, countBySite.get("S02"));
    }

    private static class BoundaryInput implements SourceFunction<Event> {
        public void run(SourceContext<Event> c) throws Exception {
            Event open = decode(payload("T1", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 10, "2.00"));
            Event use = decode(payload("T2", "S01", "DET", "USE", "2026-11-16 08:00:05.000", -3, "2.00"));
            // Out-of-order arrival within watermark window
            c.collectWithTimestamp(use, use.ms);
            c.collectWithTimestamp(open, open.ms);
            // Exact replay skipped
            c.collectWithTimestamp(decode(payload("T1", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 10, "2.00")), open.ms);
            // Same txn_id different payload -> ID_CONFLICT
            c.collectWithTimestamp(decode(payload("T1", "S01", "DET", "OPEN", "2026-11-16 08:00:00.000", 99, "2.00")), open.ms);
            c.emitWatermark(new Watermark(use.ms + 1000));
            // Late arrival after watermark -> LATE
            Event late = decode(payload("T3", "S01", "DET", "USE", "2026-11-16 08:00:02.000", -1, "2.00"));
            c.collectWithTimestamp(late, late.ms);
        }

        public void cancel() {}
    }
}
