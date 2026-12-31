package com.niit.inv;

import java.io.Serializable;
import java.time.*;
import java.time.format.*;
import java.util.*;

public class Event implements Serializable {
    public static final String[] COLUMNS = {
        "txn_id",
        "site_id",
        "sku",
        "kind",
        "event_time",
        "qty_delta",
        "unit_cost"
    };
    public static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");
    public static final DateTimeFormatter FORMAT =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSS")
                    .withResolverStyle(ResolverStyle.STRICT);
    public String topic, id, key, site, sku, action, reject;
    public int partition;
    public long offset, ms, qtyDelta, balance;
    public boolean heartbeat;
    public Map<String, String> fields = new TreeMap<>();

    public String get(String k) {
        return fields.get(k);
    }

    public long time(String k) {
        return parseTime(get(k));
    }

    public static long parseTime(String value) {
        LocalDateTime parsed = LocalDateTime.parse(value, FORMAT);
        if (parsed.getYear() < 1000 || parsed.getYear() > 9999)
            throw new DateTimeException("DATETIME range");
        return parsed.atZone(ZONE).toInstant().toEpochMilli();
    }

    public static String stamp(long ms) {
        return Instant.ofEpochMilli(ms).atZone(ZONE).format(FORMAT);
    }

    public void check(boolean ok, String reason) {
        if (!ok) throw new IllegalArgumentException(reason);
    }
}
