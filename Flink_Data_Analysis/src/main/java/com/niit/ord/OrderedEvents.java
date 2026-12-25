package com.niit.ord;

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
        if ("QUEUED".equals(e.action)) return 0;
        return "STARTED".equals(e.action) ? 1 : 2;
    }

    @Override
    public void onTimer(long time, OnTimerContext c, Collector<Event> out) throws Exception {
        List<Event> bucket = pending.get(time);
        bucket.sort(Comparator.comparingInt(OrderedEvents::rank).thenComparingLong(e -> e.offset));
        for (Event e : bucket) {
            try {
                OrderLifecycle.apply(previous.value(), e);
                previous.update(e);
            } catch (IllegalArgumentException ex) {
                e.reject = ex.getMessage();
            }
            out.collect(e);
        }
        pending.remove(time);
    }
}
