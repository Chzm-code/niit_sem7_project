package com.niit.cln;

import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.*;

public class OrderedEvents extends KeyedProcessFunction<String, Event, Event> {
    private transient MapState<Long, List<Event>> pending;
    private transient ValueState<Event> previous;

    @Override
    public void open(Configuration config) {
        pending =
                getRuntimeContext()
                        .getMapState(
                                new MapStateDescriptor<>(
                                        "by-time",
                                        Types.LONG,
                                        Types.LIST(TypeInformation.of(Event.class))));
        previous =
                getRuntimeContext().getState(new ValueStateDescriptor<>("last-valid", Event.class));
    }

    @Override
    public void processElement(Event e, Context c, Collector<Event> out) throws Exception {
        if (e.ms <= c.timerService().currentWatermark()) {
            e.reject = "LATE";
            out.collect(e);
            return;
        }
        List<Event> bucket = pending.get(e.ms);
        if (bucket == null) bucket = new ArrayList<>();
        bucket.add(e);
        pending.put(e.ms, bucket);
        c.timerService().registerEventTimeTimer(e.ms);
    }

    private static int rank(Event e) {
        switch (e.action) {
            case "CREATE":
                return 0;
            case "CLAIM":
                return 1;
            case "FINISH":
                return 2;
            default:
                return 3;
        }
    }

    @Override
    public void onTimer(long time, OnTimerContext c, Collector<Event> out) throws Exception {
        List<Event> bucket = pending.get(time);
        bucket.sort(
                Comparator.comparingInt(OrderedEvents::rank)
                        .thenComparing(e -> e.id)
                        .thenComparingLong(e -> e.offset));
        for (Event e : bucket) {
            try {
                TicketLifecycle.apply(previous.value(), e);
                previous.update(e);
            } catch (IllegalArgumentException ex) {
                e.reject = ex.getMessage();
            }
            out.collect(e);
        }
        pending.remove(time);
    }
}
