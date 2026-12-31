package com.niit.dev;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.*;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

import java.io.*;
import java.nio.charset.StandardCharsets;

/** DEV-02: merge FAULT samples of the same machine and code inside each 5-minute window. */
public final class FaultWindow {
    private FaultWindow() {}

    public static void register(DataStream<Sample> samples, JobConfig cfg) throws IOException {
        Mysql.write(
                calculate(samples),
                cfg,
                "dev_fault",
                "site_id machine_id fault_code win_start sample_n first_at last_at as_of",
                4);
    }

    static DataStream<Row> calculate(DataStream<Sample> samples) throws IOException {
        DataStream<Row> faults =
                samples.filter(e -> "FAULT".equals(e.state))
                        .map(e -> Row.of(e.site, e.key, e.code, e.get("sample_time")))
                        .returns(
                                Types.ROW_NAMED(
                                        new String[] {"site_id", "machine_id", "fault_code", "sample_time"},
                                        Types.STRING,
                                        Types.STRING,
                                        Types.STRING,
                                        Types.STRING));
        StreamTableEnvironment sql =
                StreamTableEnvironment.create(samples.getExecutionEnvironment());
        sql.getConfig().setLocalTimeZone(Sample.ZONE);
        sql.createTemporaryView(
                "fault_samples",
                sql.fromDataStream(
                        faults,
                        Schema.newBuilder()
                                .columnByMetadata("rt", DataTypes.TIMESTAMP_LTZ(3), "rowtime")
                                .watermark("rt", "SOURCE_WATERMARK()")
                                .build()));
        String query;
        try (InputStream in = FaultWindow.class.getResourceAsStream("/sql/dev_fault.sql")) {
            if (in == null) throw new FileNotFoundException("sql/dev_fault.sql");
            query = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        return sql.toDataStream(sql.sqlQuery(query))
                .map(
                        r ->
                                Row.of(
                                        r.getField(0),
                                        r.getField(1),
                                        r.getField(2),
                                        ((java.time.LocalDateTime) r.getField(3))
                                                .format(Sample.FORMAT),
                                        r.getField(4),
                                        r.getField(5),
                                        r.getField(6),
                                        ((java.time.LocalDateTime) r.getField(7))
                                                .format(Sample.FORMAT)))
                .returns(Types.GENERIC(Row.class));
    }
}