package com.niit.ord;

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
            boolean nullable = col.equals("machine_id");
            e.check(n != null && (!n.isNull() || nullable), "MISSING_" + col);
            String v = null;
            if (!n.isNull()) {
                if ("paid_amount".equals(col)) {
                    e.check(n.isNumber() || n.isTextual(), "INVALID_DECIMAL");
                    try {
                        BigDecimal amount =
                                new BigDecimal(n.asText()).setScale(2, RoundingMode.UNNECESSARY);
                        e.check(amount.signum() >= 0 && amount.precision() <= 8, "DECIMAL_RANGE");
                        v = amount.toPlainString();
                    } catch (NumberFormatException | ArithmeticException ex) {
                        throw new IllegalArgumentException("INVALID_DECIMAL");
                    }
                } else {
                    e.check(
                            n.isTextual()
                                    && !n.textValue().isBlank()
                                    && n.textValue().length() <= 64,
                            "INVALID_" + col);
                    v = n.textValue();
                }
            }
            e.fields.put(col, v);
            if (col.equals(Event.COLUMNS[0])) e.id = v;
        }
        e.check(j.size() == Event.COLUMNS.length, "UNKNOWN_FIELD");
    }

    private void validate(Event e) {
        e.site = e.get("site_id");
        e.check(catalog.sites.contains(e.site), "UNKNOWN_SITE");
        String machine = e.get("machine_id");
        if (machine != null)
            e.check(e.site.equals(catalog.machineSite.get(machine)), "UNKNOWN_MACHINE");
        e.ms = e.time("event_time");
        e.key = e.get("order_id");
        e.action = one(e, "event_type", "QUEUED", "STARTED", "COMPLETED", "CANCELLED");
        e.check(e.key.length() <= 32 && e.key.matches("O[0-9]{8}-[0-9]+"), "ORDER_ID");
        e.check(e.id.equals(e.key + "-" + e.action), "EVENT_ID");
        one(e, "program", "QUICK", "STANDARD", "DEEP");
        e.check(
                (machine != null) == Set.of("STARTED", "COMPLETED").contains(e.action),
                "ORDER_MACHINE");
        e.check(
                e.time("queued_at") <= e.ms
                        && (!"QUEUED".equals(e.action) || e.time("queued_at") == e.ms),
                "QUEUE_TIME");
        e.check(
                "COMPLETED".equals(e.action) || "0.00".equals(e.get("paid_amount")),
                "ORDER_AMOUNT");
    }

    private static String one(Event e, String k, String... values) {
        String v = e.get(k);
        e.check(Arrays.asList(values).contains(v), "INVALID_" + k);
        return v;
    }
}
