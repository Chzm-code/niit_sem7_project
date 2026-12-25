-- Run in the selected batch database (MySQL 8, Asia/Shanghai business DATETIME).
CREATE TABLE IF NOT EXISTS cfg_site (
    site_id VARCHAR(8) PRIMARY KEY, site_name VARCHAR(40) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS cfg_machine (
    machine_id VARCHAR(16) PRIMARY KEY, site_id VARCHAR(8) NOT NULL, model VARCHAR(20) NOT NULL,
    INDEX ix_machine_site (site_id, machine_id),
    FOREIGN KEY (site_id) REFERENCES cfg_site(site_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- Seed missing shared dimensions. Existing site names and equipment configuration are retained.
INSERT INTO cfg_site VALUES ('S01','一号洗衣站'),('S02','二号洗衣站')
ON DUPLICATE KEY UPDATE site_id=cfg_site.site_id;
INSERT INTO cfg_machine VALUES
 ('S01-M01','S01','A'),('S01-M02','S01','A'),('S01-M03','S01','B'),('S01-M04','S01','B'),
 ('S02-M01','S02','A'),('S02-M02','S02','A'),('S02-M03','S02','B'),('S02-M04','S02','B')
ON DUPLICATE KEY UPDATE machine_id=cfg_machine.machine_id;
CREATE TABLE IF NOT EXISTS ord_event (
    event_id VARCHAR(64) PRIMARY KEY, order_id VARCHAR(32) NOT NULL,
    site_id VARCHAR(8) NOT NULL, machine_id VARCHAR(16) NULL,
    event_type VARCHAR(12) NOT NULL, event_time DATETIME(3) NOT NULL, queued_at DATETIME(3) NOT NULL,
    program VARCHAR(12) NOT NULL, paid_amount DECIMAL(8,2) NOT NULL,
    INDEX ix_ord_site_time(site_id,event_time,event_id), INDEX ix_ord_order_time(order_id,event_time),
    FOREIGN KEY (site_id) REFERENCES cfg_site(site_id), FOREIGN KEY (machine_id) REFERENCES cfg_machine(machine_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS ord_queue (
    site_id VARCHAR(8) PRIMARY KEY, queued_n BIGINT NOT NULL, as_of DATETIME(3) NOT NULL,
    CHECK (queued_n>=0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS ord_wait (
    site_id VARCHAR(8) NOT NULL, win_start DATETIME(3) NOT NULL, wait_min DECIMAL(12,4) NOT NULL,
    sample_n BIGINT NOT NULL, as_of DATETIME(3) NOT NULL, PRIMARY KEY(site_id,win_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS ord_reject (
    topic VARCHAR(249) NOT NULL, partition_id INT NOT NULL, kafka_offset BIGINT NOT NULL,
    event_key VARCHAR(64), reason VARCHAR(80) NOT NULL, PRIMARY KEY(topic,partition_id,kafka_offset)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
