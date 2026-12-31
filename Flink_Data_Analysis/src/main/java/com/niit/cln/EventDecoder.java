package com.niit.cln;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.*;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.util.*;

public class EventDecoder implements KafkaRecordDeserializationSchema<Event> {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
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
            boolean nullable = "inspection".equals(col);
            e.check(n != null && (!n.isNull() || nullable), "MISSING_" + col);
            String v = null;
            if (!n.isNull()) {
                e.check(
                        n.isTextual()
                                && !n.textValue().isBlank()
                                && n.textValue().length() <= maxLength(col),
                        "INVALID_" + col);
                v = n.textValue();
            }
            e.fields.put(col, v);
            if ("event_id".equals(col)) e.id = v;
        }
        e.check(j.size() == Event.COLUMNS.length, "UNKNOWN_FIELD");
    }

    private static int maxLength(String col) {
        switch (col) {
            case "event_id":
                return 64;
            case "ticket_id":
                return 32;
            case "site_id":
            case "priority":
            case "inspection":
                return 8;
            case "zone":
            case "task_type":
                return 16;
            case "source":
            case "action":
                return 12;
            default:
                return 64;
        }
    }

    private void validate(Event e) {
        e.site = e.get("site_id");
        e.check(catalog.sites.contains(e.site), "UNKNOWN_SITE");
        e.key = e.get("ticket_id");
        one(e, "zone", "FLOOR", "DRUM", "DESK");
        one(e, "task_type", "MOP", "CLEAN", "DISINFECT");
        one(e, "source", "ROUTINE", "REPORT");
        one(e, "priority", "NORMAL", "HIGH");
        e.action = one(e, "action", "CREATE", "CLAIM", "FINISH", "INSPECT");
        String inspection = e.get("inspection");
        if ("INSPECT".equals(e.action)) {
            e.check("PASS".equals(inspection) || "FAIL".equals(inspection), "INVALID_inspection");
        } else {
            e.check(inspection == null, "UNEXPECTED_inspection");
        }
        e.ms = e.time("event_time");
        long dueMs = e.time("due_at");
        e.check(!"CREATE".equals(e.action) || dueMs >= e.ms, "DUE_TIME");
    }

    private static String one(Event e, String k, String... values) {
        String v = e.get(k);
        e.check(Arrays.asList(values).contains(v), "INVALID_" + k);
        return v;
    }
}
