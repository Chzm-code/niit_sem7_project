package com.niit.inv;

import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class EventGuard extends KeyedProcessFunction<String, Event, Event> {
    private transient ValueState<Event> first;

    @Override
    public void open(Configuration config) {
        first =
                getRuntimeContext()
                        .getState(new ValueStateDescriptor<>("first-payload", Event.class));
    }

    @Override
    public void processElement(Event e, Context ctx, Collector<Event> out) throws Exception {
        Event seen = first.value();
        if (seen == null) {
            first.update(e);
            if (e.ms <= ctx.timerService().currentWatermark()) e.reject = "LATE";
            out.collect(e);
        } else if (!seen.fields.equals(e.fields)) {
            e.reject = "ID_CONFLICT";
            out.collect(e);
        }
    }
}
