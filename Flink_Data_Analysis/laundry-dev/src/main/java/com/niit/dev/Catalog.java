package com.niit.dev;

import java.io.Serializable;
import java.sql.*;
import java.util.*;

public class Catalog implements Serializable {
    public final Set<String> sites = new TreeSet<>();
    public final Map<String, String> machineSite = new HashMap<>();
    public final Map<String, String> machineModel = new HashMap<>();
    public final Map<String, Integer> siteMachines = new TreeMap<>();

    public static Catalog load(JobConfig c) throws SQLException {
        Catalog d = new Catalog();
        try (Connection db = DriverManager.getConnection(c.jdbc, c.user, c.password());
                Statement s = db.createStatement()) {
            try (ResultSet r = s.executeQuery("SELECT site_id FROM cfg_site")) {
                while (r.next()) d.sites.add(r.getString(1));
            }
            try (ResultSet r = s.executeQuery("SELECT machine_id, site_id, model FROM cfg_machine")) {
                while (r.next()) {
                    String machine = r.getString(1), site = r.getString(2);
                    d.machineSite.put(machine, site);
                    d.machineModel.put(machine, r.getString(3));
                    d.siteMachines.merge(site, 1, Integer::sum);
                }
            }
        }
        if (d.sites.isEmpty() || d.machineSite.isEmpty())
            throw new IllegalStateException("Missing dimension rows");
        return d;
    }
}