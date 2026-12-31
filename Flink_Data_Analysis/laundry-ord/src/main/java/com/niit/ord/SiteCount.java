package com.niit.ord;

import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

public class SiteCount extends KeyedProcessFunction<String, Event, Row> {
    private transient ValueState<Long> count, latest;

    @Override
    public void open(Configuration conf) {
        count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Long.class));
        latest = getRuntimeContext().getState(new ValueStateDescriptor<>("latest", Long.class));
    }

    @Override
    public void processElement(Event e, Context c, Collector<Row> out) throws Exception {
        if (e.heartbeat && count.value() != null) return;
        long total = (count.value() == null ? 0 : count.value()) + e.delta;
        long time = e.heartbeat || latest.value() == null ? e.ms : Math.max(e.ms, latest.value());
        count.update(total);
        if (!e.heartbeat) latest.update(time);
        out.collect(Row.of(e.site, total, Event.stamp(time)));
    }
}
