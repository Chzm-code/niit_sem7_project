-- Run in the selected batch database (MySQL 8, Asia/Shanghai business DATETIME).
CREATE TABLE IF NOT EXISTS cfg_site (
    site_id VARCHAR(8) PRIMARY KEY, site_name VARCHAR(40) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- Seed missing shared site rows without overwriting existing names.
INSERT INTO cfg_site VALUES ('S01','一号洗衣站'),('S02','二号洗衣站')
ON DUPLICATE KEY UPDATE site_id=cfg_site.site_id;
CREATE TABLE IF NOT EXISTS cln_event (
    event_id VARCHAR(64) PRIMARY KEY,
    ticket_id VARCHAR(32) NOT NULL,
    site_id VARCHAR(8) NOT NULL,
    zone VARCHAR(16) NOT NULL,
    task_type VARCHAR(16) NOT NULL,
    source VARCHAR(12) NOT NULL,
    priority VARCHAR(8) NOT NULL,
    action VARCHAR(12) NOT NULL,
    inspection VARCHAR(8) NULL,
    event_time DATETIME(3) NOT NULL,
    due_at DATETIME(3) NOT NULL,
    INDEX ix_cln_site_time (site_id, event_time, event_id),
    INDEX ix_cln_ticket_time (ticket_id, event_time),
    FOREIGN KEY (site_id) REFERENCES cfg_site(site_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS cln_pending (
    site_id VARCHAR(8) PRIMARY KEY,
    pending_n BIGINT NOT NULL,
    as_of DATETIME(3) NOT NULL,
    CHECK (pending_n >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS cln_late (
    site_id VARCHAR(8) NOT NULL,
    win_start DATETIME(3) NOT NULL,
    late_n BIGINT NOT NULL,
    as_of DATETIME(3) NOT NULL,
    PRIMARY KEY (site_id, win_start),
    CHECK (late_n > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS cln_reject (
    topic VARCHAR(249) NOT NULL,
    partition_id INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    event_key VARCHAR(64),
    reason VARCHAR(80) NOT NULL,
    PRIMARY KEY (topic, partition_id, kafka_offset)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
