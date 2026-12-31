package com.niit.inv;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.*;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

import java.io.*;
import java.nio.charset.StandardCharsets;

public final class BurstWindow {
    private BurstWindow() {}

    public static void register(DataStream<Event> events, Catalog dims, JobConfig cfg)
            throws IOException {
        Mysql.write(
                calculate(events, dims),
                cfg,
                "inv_burst",
                "site_id sku win_start used_qty as_of",
                3);
    }

    static DataStream<Row> calculate(DataStream<Event> events, Catalog dims) throws IOException {
        DataStream<Row> uses =
                events.filter(e -> "USE".equals(e.action))
                        .map(
                                e ->
                                        Row.of(
                                                e.site,
                                                e.sku,
                                                -e.qtyDelta,
                                                dims.skuBurstLimit.get(e.sku).longValue()))
                        .returns(
                                Types.ROW_NAMED(
                                        new String[] {"site_id", "sku", "used_qty", "burst_limit"},
                                        Types.STRING,
                                        Types.STRING,
                                        Types.LONG,
                                        Types.LONG));
        StreamTableEnvironment sql =
                StreamTableEnvironment.create(events.getExecutionEnvironment());
        sql.getConfig().setLocalTimeZone(Event.ZONE);
        sql.createTemporaryView(
                "stock_uses",
                sql.fromDataStream(
                        uses,
                        Schema.newBuilder()
                                .columnByMetadata("rt", DataTypes.TIMESTAMP_LTZ(3), "rowtime")
                                .watermark("rt", "SOURCE_WATERMARK()")
                                .build()));
        String query;
        try (InputStream in = BurstWindow.class.getResourceAsStream("/sql/inv_burst.sql")) {
            if (in == null) throw new FileNotFoundException("sql/inv_burst.sql");
            query = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        return sql.toDataStream(sql.sqlQuery(query))
                .map(
                        r ->
                                Row.of(
                                        r.getField(0),
                                        r.getField(1),
                                        ((java.time.LocalDateTime) r.getField(2))
                                                .format(Event.FORMAT),
                                        r.getField(3),
                                        ((java.time.LocalDateTime) r.getField(4))
                                                .format(Event.FORMAT)))
                .returns(Types.GENERIC(Row.class));
    }
}
