package com.niit.dev;

import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.*;

public class OrderedSamples extends KeyedProcessFunction<String, Sample, Sample> {
    private transient MapState<Long, List<Sample>> pending;

    @Override
    public void open(Configuration config) {
        pending =
                getRuntimeContext()
                        .getMapState(
                                new MapStateDescriptor<>(
                                        "samples-by-time",
                                        Types.LONG,
                                        Types.LIST(TypeInformation.of(Sample.class))));
    }

    @Override
    public void processElement(Sample e, Context c, Collector<Sample> out) throws Exception {
        if (e.ms <= c.timerService().currentWatermark()) {
            e.reject = "LATE";
            out.collect(e);
            return;
        }
        List<Sample> bucket = pending.get(e.ms);
        if (bucket == null) bucket = new ArrayList<>();
        bucket.add(e);
        pending.put(e.ms, bucket);
        c.timerService().registerEventTimeTimer(e.ms);
    }

    @Override
    public void onTimer(long time, OnTimerContext c, Collector<Sample> out) throws Exception {
        List<Sample> bucket = pending.get(time);
        if (bucket == null) return;
        bucket.sort(Comparator.comparingLong((Sample s) -> s.ms).thenComparingLong(s -> s.offset));
        for (Sample e : bucket) out.collect(e);
        pending.remove(time);
    }
}