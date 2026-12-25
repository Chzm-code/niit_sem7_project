package com.niit.ord;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.*;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

import java.io.*;
import java.nio.charset.StandardCharsets;

public final class WaitWindow {
    private WaitWindow() {}

    public static void register(DataStream<Event> events, JobConfig cfg) throws IOException {
        Mysql.write(
                calculate(events), cfg, "ord_wait", "site_id win_start wait_min sample_n as_of", 2);
    }

    static DataStream<Row> calculate(DataStream<Event> events) throws IOException {
        DataStream<Row> starts =
                events.filter(e -> "STARTED".equals(e.action))
                        .map(e -> Row.of(e.site, e.ms - e.time("queued_at")))
                        .returns(
                                Types.ROW_NAMED(
                                        new String[] {"site_id", "wait_ms"},
                                        Types.STRING,
                                        Types.LONG));
        StreamTableEnvironment sql =
                StreamTableEnvironment.create(events.getExecutionEnvironment());
        sql.getConfig().setLocalTimeZone(Event.ZONE);
        sql.createTemporaryView(
                "order_starts",
                sql.fromDataStream(
                        starts,
                        Schema.newBuilder()
                                .columnByMetadata("rt", DataTypes.TIMESTAMP_LTZ(3), "rowtime")
                                .watermark("rt", "SOURCE_WATERMARK()")
                                .build()));
        String query;
        try (InputStream in = WaitWindow.class.getResourceAsStream("/sql/ord_wait.sql")) {
            if (in == null) throw new FileNotFoundException("sql/ord_wait.sql");
            query = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        return sql.toDataStream(sql.sqlQuery(query))
                .map(
                        r ->
                                Row.of(
                                        r.getField(0),
                                        ((java.time.LocalDateTime) r.getField(1))
                                                .format(Event.FORMAT),
                                        r.getField(2),
                                        r.getField(3),
                                        ((java.time.LocalDateTime) r.getField(4))
                                                .format(Event.FORMAT)))
                .returns(Types.GENERIC(Row.class));
    }
}
