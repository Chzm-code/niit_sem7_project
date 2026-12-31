package com.niit.cln;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.*;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

import java.io.*;
import java.nio.charset.StandardCharsets;

public final class LateWindow {
    private LateWindow() {}

    public static void register(DataStream<Event> events, JobConfig cfg) throws IOException {
        Mysql.write(
                calculate(events), cfg, "cln_late", "site_id win_start late_n as_of", 2);
    }

    static DataStream<Row> calculate(DataStream<Event> events) throws IOException {
        DataStream<Row> lateFinishes =
                events.filter(e -> "FINISH".equals(e.action) && e.ms > e.time("due_at"))
                        .map(e -> Row.of(e.site, e.key))
                        .returns(
                                Types.ROW_NAMED(
                                        new String[] {"site_id", "ticket_id"},
                                        Types.STRING,
                                        Types.STRING));
        StreamTableEnvironment sql =
                StreamTableEnvironment.create(events.getExecutionEnvironment());
        sql.getConfig().setLocalTimeZone(Event.ZONE);
        sql.createTemporaryView(
                "late_finishes",
                sql.fromDataStream(
                        lateFinishes,
                        Schema.newBuilder()
                                .columnByMetadata("rt", DataTypes.TIMESTAMP_LTZ(3), "rowtime")
                                .watermark("rt", "SOURCE_WATERMARK()")
                                .build()));
        String query;
        try (InputStream in = LateWindow.class.getResourceAsStream("/sql/cln_late.sql")) {
            if (in == null) throw new FileNotFoundException("sql/cln_late.sql");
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
                                        ((java.time.LocalDateTime) r.getField(3))
                                                .format(Event.FORMAT)))
                .returns(Types.GENERIC(Row.class));
    }
}
