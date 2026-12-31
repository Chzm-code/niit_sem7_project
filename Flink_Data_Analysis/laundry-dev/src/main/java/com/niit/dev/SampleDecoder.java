package com.niit.dev;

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

public class SampleDecoder implements KafkaRecordDeserializationSchema<Sample> {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private final Catalog catalog;

    public SampleDecoder(Catalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public TypeInformation<Sample> getProducedType() {
        return TypeInformation.of(Sample.class);
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Sample> out) {
        Sample e = new Sample();
        e.topic = record.topic();
        e.partition = record.partition();
        e.offset = record.offset();
        try {
            JsonNode j = record.value() == null ? null : JSON.readTree(record.value());
            e.check(j != null && j.isObject(), "INVALID_JSON");
            if ("HEARTBEAT".equals(j.path("kind").asText())) {
                e.check(j.size() == 2, "INVALID_HEARTBEAT");
                e.ms = Sample.parseTime(j.path("clock_time").asText());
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

    private void readFields(JsonNode j, Sample e) {
        for (String col : Sample.COLUMNS) {
            JsonNode n = j.get(col);
            e.check(n != null, "MISSING_" + col);
            String v;
            if ("interval_wh".equals(col)) {
                e.check(n.isNumber() || n.isTextual(), "INVALID_DECIMAL");
                try {
                    BigDecimal wh =
                            new BigDecimal(n.asText()).setScale(2, RoundingMode.UNNECESSARY);
                    e.check(wh.signum() >= 0 && wh.precision() <= 8, "DECIMAL_RANGE");
                    v = wh.toPlainString();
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
            e.fields.put(col, v);
            if (col.equals(Sample.COLUMNS[0])) e.id = v;
        }
        e.check(j.size() == Sample.COLUMNS.length, "UNKNOWN_FIELD");
    }

    private void validate(Sample e) {
        e.site = e.get("site_id");
        e.check(catalog.sites.contains(e.site), "UNKNOWN_SITE");
        String machine = e.get("machine_id");
        e.check(e.site.equals(catalog.machineSite.get(machine)), "UNKNOWN_MACHINE");
        e.check(
                catalog.machineModel.get(machine).equals(e.get("model")),
                "MODEL_MISMATCH");
        e.ms = e.time("sample_time");
        e.key = machine;
        e.state = one(e, "state", "IDLE", "RUN", "FAULT", "REPAIR");
        e.code = one(e, "fault_code", "NONE", "MOTOR", "DRAIN");
        e.check(
                Set.of("IDLE", "RUN").contains(e.state)
                        ? "NONE".equals(e.code)
                        : !"NONE".equals(e.code),
                "FAULT_CODE");
    }

    private static String one(Sample e, String k, String... values) {
        String v = e.get(k);
        e.check(Arrays.asList(values).contains(v), "INVALID_" + k);
        return v;
    }
}