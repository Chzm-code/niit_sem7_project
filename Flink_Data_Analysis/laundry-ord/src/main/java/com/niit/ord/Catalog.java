package com.niit.ord;

import java.io.Serializable;
import java.sql.*;
import java.util.*;

public class Catalog implements Serializable {
    public final Set<String> sites = new TreeSet<>();
    public final Map<String, String> machineSite = new HashMap<>();

    public static Catalog load(JobConfig c) throws SQLException {
        Catalog d = new Catalog();
        try (Connection db = DriverManager.getConnection(c.jdbc, c.user, c.password());
                Statement s = db.createStatement()) {
            try (ResultSet r = s.executeQuery("SELECT site_id FROM cfg_site")) {
                while (r.next()) d.sites.add(r.getString(1));
            }
            try (ResultSet r = s.executeQuery("SELECT machine_id, site_id FROM cfg_machine")) {
                while (r.next()) {
                    d.machineSite.put(r.getString(1), r.getString(2));
                }
            }
        }
        if (d.sites.isEmpty() || d.machineSite.isEmpty())
            throw new IllegalStateException("Missing dimension rows");
        return d;
    }
}
