-- Run in the selected batch database (MySQL 8, Asia/Shanghai business DATETIME).
CREATE TABLE IF NOT EXISTS cfg_site (
    site_id VARCHAR(8) PRIMARY KEY, site_name VARCHAR(40) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS cfg_sku (
    sku VARCHAR(16) PRIMARY KEY,
    unit VARCHAR(8) NOT NULL,
    burst_limit INT NOT NULL,
    batch_qty INT NOT NULL,
    unit_cost DECIMAL(8,2) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- Seed missing shared dimension rows without overwriting existing values.
INSERT INTO cfg_site VALUES ('S01','一号洗衣站'),('S02','二号洗衣站')
ON DUPLICATE KEY UPDATE site_id=cfg_site.site_id;
INSERT INTO cfg_sku VALUES
 ('DET','瓶',5,10,2.00),('BAG','卷',8,20,1.50),('PAD','片',10,30,0.80)
ON DUPLICATE KEY UPDATE sku=cfg_sku.sku;
CREATE TABLE IF NOT EXISTS inv_txn (
    txn_id VARCHAR(64) PRIMARY KEY,
    site_id VARCHAR(8) NOT NULL,
    sku VARCHAR(16) NOT NULL,
    kind VARCHAR(12) NOT NULL,
    event_time DATETIME(3) NOT NULL,
    qty_delta INT NOT NULL,
    unit_cost DECIMAL(8,2) NOT NULL,
    INDEX ix_inv_site_time (site_id, event_time, txn_id),
    INDEX ix_inv_site_sku_time (site_id, sku, event_time),
    FOREIGN KEY (site_id) REFERENCES cfg_site(site_id),
    FOREIGN KEY (sku) REFERENCES cfg_sku(sku)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS inv_balance (
    site_id VARCHAR(8) NOT NULL,
    sku VARCHAR(16) NOT NULL,
    qty BIGINT NOT NULL,
    as_of DATETIME(3) NOT NULL,
    PRIMARY KEY (site_id, sku),
    CHECK (qty >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS inv_burst (
    site_id VARCHAR(8) NOT NULL,
    sku VARCHAR(16) NOT NULL,
    win_start DATETIME(3) NOT NULL,
    used_qty BIGINT NOT NULL,
    as_of DATETIME(3) NOT NULL,
    PRIMARY KEY (site_id, sku, win_start),
    CHECK (used_qty > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS inv_reject (
    topic VARCHAR(249) NOT NULL,
    partition_id INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    event_key VARCHAR(64),
    reason VARCHAR(80) NOT NULL,
    PRIMARY KEY (topic, partition_id, kafka_offset)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
