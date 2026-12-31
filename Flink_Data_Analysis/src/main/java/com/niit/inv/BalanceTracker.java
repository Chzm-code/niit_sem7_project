package com.niit.inv;

import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

public class BalanceTracker extends KeyedProcessFunction<String, Event, Row> {
    private transient ValueState<Long> total, latest;

    @Override
    public void open(Configuration conf) {
        total = getRuntimeContext().getState(new ValueStateDescriptor<>("balance", Long.class));
        latest = getRuntimeContext().getState(new ValueStateDescriptor<>("latest", Long.class));
    }

    @Override
    public void processElement(Event e, Context c, Collector<Row> out) throws Exception {
        long next = (total.value() == null ? 0L : total.value()) + e.qtyDelta;
        long time = latest.value() == null ? e.ms : Math.max(e.ms, latest.value());
        total.update(next);
        latest.update(time);
        out.collect(Row.of(e.site, e.sku, next, Event.stamp(time)));
    }
}
