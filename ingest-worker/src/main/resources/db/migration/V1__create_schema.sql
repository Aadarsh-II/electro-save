-- All DATETIME values are UTC.

-- Raw readings. The primary key is the idempotency key: a redelivered or repeated
-- (device, timestamp) pair is ignored by INSERT IGNORE.
-- Partitioned by day so retention is DROP PARTITION, not DELETE. The ingest worker splits
-- daily partitions out of p_future (see PartitionMaintainer). MySQL requires the partition
-- column in every unique key, which the primary key already satisfies.
CREATE TABLE readings (
    device_id   VARCHAR(64) NOT NULL,
    reading_ts  DATETIME(3) NOT NULL,
    power_w     DOUBLE      NOT NULL,
    energy_wh   DOUBLE      NOT NULL,
    ingested_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    PRIMARY KEY (device_id, reading_ts)
) ENGINE = InnoDB
  PARTITION BY RANGE COLUMNS (reading_ts) (
    PARTITION p_future VALUES LESS THAN (MAXVALUE)
);

-- Hourly rollups, recomputed from readings for every device-hour a batch touches.
-- Dashboards read these (through Redis) instead of scanning raw readings.
CREATE TABLE usage_hourly (
    device_id   VARCHAR(64) NOT NULL,
    hour_start  DATETIME    NOT NULL,
    energy_wh   DOUBLE      NOT NULL,
    avg_power_w DOUBLE      NOT NULL,
    max_power_w DOUBLE      NOT NULL,
    samples     INT         NOT NULL,
    updated_at  DATETIME(3) NOT NULL,
    PRIMARY KEY (device_id, hour_start)
) ENGINE = InnoDB;

-- Latest known state per device. Only moves forward in time.
CREATE TABLE device_state (
    device_id  VARCHAR(64) NOT NULL PRIMARY KEY,
    last_seen  DATETIME(3) NOT NULL,
    power_w    DOUBLE      NOT NULL,
    energy_wh  DOUBLE      NOT NULL,
    first_seen DATETIME(3) NOT NULL,
    updated_at DATETIME(3) NOT NULL
) ENGINE = InnoDB;
