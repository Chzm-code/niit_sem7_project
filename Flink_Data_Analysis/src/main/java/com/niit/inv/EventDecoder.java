package com.niit.inv;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.*;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.math.*;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.util.*;

public class EventDecoder implements KafkaRecordDeserializationSchema<Event> {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private final Catalog catalog;

    public EventDecoder(Catalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return TypeInformation.of(Event.class);
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Event> out) {
        Event e = new Event();
        e.topic = record.topic();
        e.partition = record.partition();
        e.offset = record.offset();
        try {
            JsonNode j = record.value() == null ? null : JSON.readTree(record.value());
            e.check(j != null && j.isObject(), "INVALID_JSON");
            if ("HEARTBEAT".equals(j.path("kind").asText())) {
                e.check(j.size() == 2, "INVALID_HEARTBEAT");
                e.ms = Event.parseTime(j.path("clock_time").asText());
                e.heartbeat = true;
            } else {
                readFields(j, e);
                validate(e);
                e.check(
                        record.key() != null
                                && e.key.equals(new String(record.key(), StandardCharsets.UTF_8)),
                        "KAFKA_KEY");
            }
        } catch (DateTimeException ex) {
            e.reject = "INVALID_TIME";
        } catch (IllegalArgumentException ex) {
            e.reject = ex.getMessage();
        } catch (java.io.IOException ex) {
            e.reject = "INVALID_JSON";
        }
        out.collect(e);
    }

    private void readFields(JsonNode j, Event e) {
        for (String col : Event.COLUMNS) {
            JsonNode n = j.get(col);
            e.check(n != null && !n.isNull(), "MISSING_" + col);
            String v;
            if ("qty_delta".equals(col)) {
                e.check(n.isIntegralNumber() || n.isTextual(), "INVALID_qty_delta");
                try {
                    String raw = n.isIntegralNumber() ? n.asText() : n.textValue();
                    e.check(raw.matches("-?[0-9]+"), "INVALID_qty_delta");
                    int parsed = Integer.parseInt(raw);
                    e.qtyDelta = parsed;
                    v = Integer.toString(parsed);
                } catch (NumberFormatException ex) {
                    throw new IllegalArgumentException("INVALID_qty_delta");
                }
            } else if ("unit_cost".equals(col)) {
                e.check(n.isNumber() || n.isTextual(), "INVALID_DECIMAL");
                try {
                    BigDecimal cost =
                            new BigDecimal(n.asText()).setScale(2, RoundingMode.UNNECESSARY);
                    e.check(cost.signum() >= 0 && cost.precision() <= 8, "DECIMAL_RANGE");
                    v = cost.toPlainString();
                } catch (NumberFormatException | ArithmeticException ex) {
                    throw new IllegalArgumentException("INVALID_DECIMAL");
                }
            } else {
                e.check(
                        n.isTextual()
                                && !n.textValue().isBlank()
                                && n.textValue().length() <= maxLength(col),
                        "INVALID_" + col);
                v = n.textValue();
            }
            e.fields.put(col, v);
            if ("txn_id".equals(col)) e.id = v;
        }
        e.check(j.size() == Event.COLUMNS.length, "UNKNOWN_FIELD");
    }

    private static int maxLength(String col) {
        switch (col) {
            case "txn_id":
                return 64;
            case "site_id":
                return 8;
            case "sku":
                return 16;
            case "kind":
                return 12;
            default:
                return 64;
        }
    }

    private void validate(Event e) {
        e.site = e.get("site_id");
        e.check(catalog.sites.contains(e.site), "UNKNOWN_SITE");
        e.sku = e.get("sku");
        e.check(catalog.skuBurstLimit.containsKey(e.sku), "UNKNOWN_SKU");
        e.key = e.site + ":" + e.sku;
        e.action = one(e, "kind", "OPEN", "RECEIPT", "USE", "LOSS", "ADJUST");
        e.ms = e.time("event_time");
        boolean signOk;
        switch (e.action) {
            case "OPEN":
                signOk = e.qtyDelta >= 0;
                break;
            case "RECEIPT":
                signOk = e.qtyDelta > 0;
                break;
            case "USE":
            case "LOSS":
                signOk = e.qtyDelta < 0;
                break;
            default:
                signOk = e.qtyDelta != 0;
                break;
        }
        e.check(signOk, "INVALID_QTY_SIGN");
    }

    private static String one(Event e, String k, String... values) {
        String v = e.get(k);
        e.check(Arrays.asList(values).contains(v), "INVALID_" + k);
        return v;
    }
}
