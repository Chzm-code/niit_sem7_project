package com.niit.cln;

import java.io.*;
import java.net.URI;
import java.nio.file.*;
import java.util.*;

public final class JobConfig implements Serializable {
    public String brokers, topic, group, offset, checkpoint, jdbc, user, secretVariable;

    public String password() {
        String value = System.getenv(secretVariable);
        if (value == null || value.isBlank())
            throw new IllegalArgumentException("Missing environment variable " + secretVariable);
        return value;
    }

    public static JobConfig load(String[] args) throws IOException {
        if (args.length != 2 || !"--config".equals(args[0]))
            throw new IllegalArgumentException("Expected --config FILE");
        Properties p = new Properties();
        try (Reader r = Files.newBufferedReader(Path.of(args[1]))) {
            p.load(r);
        }
        JobConfig c = new JobConfig();
        String prefix = "cln.";
        c.brokers = required(p, "kafka.bootstrap");
        c.topic = p.getProperty(prefix + "topic", "laundry_clean_events").trim();
        c.group = required(p, prefix + "group");
        c.offset = required(p, "kafka.start");
        if (!Set.of("earliest", "latest", "committed").contains(c.offset))
            throw new IllegalArgumentException("Invalid kafka.start");
        c.checkpoint = required(p, "checkpoint.uri");
        if (!URI.create(c.checkpoint).isAbsolute())
            throw new IllegalArgumentException("Absolute checkpoint URI required");
        if (!"Asia/Shanghai".equals(required(p, "timezone")))
            throw new IllegalArgumentException("Expected Asia/Shanghai");
        c.jdbc = required(p, "mysql.url");
        if (!c.jdbc.startsWith("jdbc:mysql://")
                || !c.brokers.matches("[^\\s:]+:[0-9]+(,[^\\s:]+:[0-9]+)*")
                || !c.topic.matches("[A-Za-z0-9._-]{1,249}"))
            throw new IllegalArgumentException("Invalid endpoint/topic");
        c.user = required(p, prefix + "user");
        c.secretVariable = required(p, prefix + "password.env");
        c.password();
        return c;
    }

    private static String required(Properties p, String key) {
        String value = p.getProperty(key, "").trim();
        if (value.isEmpty()) throw new IllegalArgumentException("Missing setting " + key);
        return value;
    }
}
