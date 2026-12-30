package com.niit.dev;

import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

import java.util.*;

/**
 * DEV-01: per-site one-minute event-time window. Each machine's last sample in the
 * window decides idle (IDLE without fault). Configured machines missing from the window
 * count as unknown. Site clock pulses fill windows with no samples at all.
 */
public class IdleWindow extends KeyedProcessFunction<String, Sample, Row> {
    static final long MINUTE = 60_000L;
    private final HashMap<String, Integer> siteMachines;

    private transient MapState<String, String> windows;
    private transient ValueState<Long> lastClock;

    public IdleWindow(Map<String, Integer> siteMachines) {
        this.siteMachines = new HashMap<>(siteMachines);
    }

    @Override
    public void open(Configuration config) {
        windows =
                getRuntimeContext()
                        .getMapState(
                                new MapStateDescriptor<>(
                                        "idle-windows", Types.STRING, Types.STRING));
        lastClock = getRuntimeContext().getState(new ValueStateDescriptor<>("last-clock", Long.class));
    }

    private static long windowStart(long ms) {
        return Math.floorDiv(ms, MINUTE) * MINUTE;
    }

    @Override
    public void processElement(Sample e, Context c, Collector<Row> out) throws Exception {
        if (e.heartbeat) {
            Long previous = lastClock.value();
            long win = windowStart(e.ms);
            // Continuous replay clock ticks every business minute; a large jump is an overnight gap.
            if (previous != null && e.ms - previous <= 120_000L) {
                c.timerService().registerEventTimeTimer(win);
            }
            lastClock.update(e.ms);
            return;
        }
        long win = windowStart(e.ms);
        String k = win + "|" + e.key;
        String old = windows.get(k);
        if (old == null || Long.parseLong(old.substring(0, old.indexOf('|'))) <= e.ms) {
            windows.put(k, e.ms + "|" + e.state);
        }
        c.timerService().registerEventTimeTimer(win + MINUTE);
    }

    @Override
    public void onTimer(long time, OnTimerContext c, Collector<Row> out) throws Exception {
        long win = time - MINUTE;
        String prefix = win + "|";
        int idle = 0, known = 0;
        List<String> matched = new ArrayList<>();
        Iterator<Map.Entry<String, String>> it = windows.iterator();
        while (it.hasNext()) {
            Map.Entry<String, String> entry = it.next();
            if (entry.getKey().startsWith(prefix)) matched.add(entry.getKey());
        }
        for (String k : matched) {
            String value = windows.get(k);
            String state = value.substring(value.indexOf('|') + 1);
            if ("IDLE".equals(state)) idle++;
            known++;
            windows.remove(k);
        }
        int total = siteMachines.getOrDefault(c.getCurrentKey(), 0);
        out.collect(Row.of(c.getCurrentKey(), Sample.stamp(win), idle, Math.max(0, total - known), Sample.stamp(time)));
    }
}