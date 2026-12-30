package com.niit.dev;

import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class SampleGuard extends KeyedProcessFunction<String, Sample, Sample> {
    private transient ValueState<Sample> first;

    @Override
    public void open(Configuration config) {
        first =
                getRuntimeContext()
                        .getState(new ValueStateDescriptor<>("first-payload", Sample.class));
    }

    @Override
    public void processElement(Sample e, Context ctx, Collector<Sample> out) throws Exception {
        Sample seen = first.value();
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