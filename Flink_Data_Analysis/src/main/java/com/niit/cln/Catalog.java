package com.niit.cln;

import java.io.Serializable;
import java.sql.*;
import java.util.*;

public class Catalog implements Serializable {
    public final Set<String> sites = new TreeSet<>();

    public static Catalog load(JobConfig c) throws SQLException {
        Catalog d = new Catalog();
        try (Connection db = DriverManager.getConnection(c.jdbc, c.user, c.password());
                Statement s = db.createStatement();
                ResultSet r = s.executeQuery("SELECT site_id FROM cfg_site")) {
            while (r.next()) d.sites.add(r.getString(1));
        }
        if (d.sites.isEmpty()) throw new IllegalStateException("Missing dimension rows");
        return d;
    }
}
