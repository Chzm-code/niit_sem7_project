package com.niit.inv;

import org.apache.flink.connector.jdbc.*;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.types.Row;

import java.util.*;
import java.util.stream.Collectors;

public final class Mysql {
    private Mysql() {}

    public static void write(
            DataStream<Row> rows, JobConfig config, String table, String columns, int keyCount) {
        String[] cols = columns.split(" ");
        String updates =
                Arrays.stream(cols)
                        .skip(keyCount)
                        .map(s -> s + "=VALUES(" + s + ")")
                        .collect(Collectors.joining(","));
        String sql =
                "INSERT INTO "
                        + table
                        + " ("
                        + String.join(",", cols)
                        + ") VALUES ("
                        + String.join(",", Collections.nCopies(cols.length, "?"))
                        + ") ON DUPLICATE KEY UPDATE "
                        + updates;
        rows.addSink(
                        JdbcSink.sink(
                                sql,
                                (ps, row) -> {
                                    for (int i = 0; i < row.getArity(); i++)
                                        ps.setObject(i + 1, row.getField(i));
                                },
                                JdbcExecutionOptions.builder()
                                        .withBatchSize(256)
                                        .withBatchIntervalMs(500)
                                        .withMaxRetries(3)
                                        .build(),
                                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                        .withUrl(config.jdbc)
                                        .withDriverName("com.mysql.cj.jdbc.Driver")
                                        .withUsername(config.user)
                                        .withPassword(config.password())
                                        .build()))
                .name("MySQL " + table)
                .uid("mysql-" + table)
                .setParallelism(1);
    }

    public static Row detail(Event e) {
        Row r = new Row(Event.COLUMNS.length);
        for (int i = 0; i < Event.COLUMNS.length; i++) {
            String col = Event.COLUMNS[i];
            r.setField(i, "qty_delta".equals(col) ? (int) e.qtyDelta : e.get(col));
        }
        return r;
    }
}
