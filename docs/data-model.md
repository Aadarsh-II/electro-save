# Data model

MySQL is the source of truth. MQTT and Kafka carry the same `Reading` JSON. Redis holds derived copies that can be thrown away at any time.

All timestamps are UTC. `DATETIME` columns store UTC wall-clock time. Both services connect with `connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true` and bind `LocalDateTime` values, so no time-zone conversion happens anywhere.

## MySQL

The schema lives in [`ingest-worker/src/main/resources/db/migration`](../ingest-worker/src/main/resources/db/migration) and is applied by Flyway when the ingest worker starts. `read-api` waits for the ingest worker to be healthy before starting, so the schema exists by the time it queries.

```mermaid
erDiagram
    device_state ||--o{ readings : "device_id"
    device_state ||--o{ usage_hourly : "device_id"
    usage_hourly ||--|{ readings : "aggregates one hour of"

    readings {
        VARCHAR device_id PK "VARCHAR(64)"
        DATETIME reading_ts PK "DATETIME(3) UTC, partition key"
        DOUBLE power_w "instantaneous watts"
        DOUBLE energy_wh "Wh since the previous reading"
        DATETIME ingested_at "DATETIME(3), set by MySQL"
    }
    usage_hourly {
        VARCHAR device_id PK "VARCHAR(64)"
        DATETIME hour_start PK "UTC, start of the hour"
        DOUBLE energy_wh "SUM(energy_wh)"
        DOUBLE avg_power_w "AVG(power_w)"
        DOUBLE max_power_w "MAX(power_w)"
        INT samples "COUNT(*)"
        DATETIME updated_at "DATETIME(3)"
    }
    device_state {
        VARCHAR device_id PK "VARCHAR(64)"
        DATETIME last_seen "DATETIME(3), newest reading"
        DOUBLE power_w "from the newest reading"
        DOUBLE energy_wh "from the newest reading"
        DATETIME first_seen "DATETIME(3), oldest reading"
        DATETIME updated_at "DATETIME(3)"
    }
```

The relationships are logical. There are no foreign keys, because InnoDB doesn't support them on partitioned tables, and the ingest worker is the only writer anyway.

### `readings`

One row per reading. Raw data, kept for `READINGS_RETENTION_DAYS` (30 by default).

| Column | Type | Notes |
|---|---|---|
| `device_id` | `VARCHAR(64)` | Matches `^[A-Za-z0-9._-]{1,64}$` |
| `reading_ts` | `DATETIME(3)` | Device timestamp, truncated to milliseconds |
| `power_w` | `DOUBLE` | Instantaneous power in watts, ≥ 0 |
| `energy_wh` | `DOUBLE` | Energy since the device's previous reading, in watt-hours, ≥ 0. This is a delta, not a cumulative meter value, so usage over any period is a plain sum. |
| `ingested_at` | `DATETIME(3)` | `UTC_TIMESTAMP(3)` at insert. The gap from `reading_ts` shows how late data was. |

- **Primary key `(device_id, reading_ts)`** is the idempotency key. `INSERT IGNORE` skips any reading already stored, whether it came from a device retry, MQTT redelivery, or a Kafka replay. Two different readings from one device in the same millisecond would collide. Meters report every few seconds, so this is accepted.
- The key also serves the main access pattern, one device over a time range: the rollup recompute and any raw-data query.

### `usage_hourly`

One row per device per UTC hour that has readings. This is what dashboards read (through Redis), so they never scan raw readings. Rollups are kept after raw partitions are dropped.

| Column | Type | Notes |
|---|---|---|
| `device_id` | `VARCHAR(64)` | |
| `hour_start` | `DATETIME` | Start of the UTC hour, e.g. `2026-12-10 03:00:00` |
| `energy_wh` | `DOUBLE` | `SUM(readings.energy_wh)` for the hour |
| `avg_power_w` | `DOUBLE` | `AVG(readings.power_w)` |
| `max_power_w` | `DOUBLE` | `MAX(readings.power_w)` |
| `samples` | `INT` | Number of readings in the hour |
| `updated_at` | `DATETIME(3)` | Time of the last recompute |

The ingest worker recomputes every `(device, hour)` a batch touches from the raw rows, with `INSERT … SELECT … ON DUPLICATE KEY UPDATE`. It never adds to the existing value, so duplicates and replays can't double-count, and late readings land in the right hour. `scripts/smoke-test.sh` checks that every row equals the aggregate of its raw readings.

### `device_state`

One row per device: the newest known reading.

| Column | Type | Notes |
|---|---|---|
| `device_id` | `VARCHAR(64)` | Primary key. Also the keyset for `GET /api/devices` pagination. |
| `last_seen` | `DATETIME(3)` | Timestamp of the newest reading. Only ever moves forward. |
| `power_w`, `energy_wh` | `DOUBLE` | Values from that newest reading |
| `first_seen` | `DATETIME(3)` | Oldest reading seen (`LEAST` of old and new) |
| `updated_at` | `DATETIME(3)` | Time of the last upsert |

The upsert applies "newer wins": `power_w` and `energy_wh` change only if the incoming reading's timestamp is after `last_seen`. A late or replayed reading leaves the row as it is.

### Partitioning of `readings`

`readings` is `PARTITION BY RANGE COLUMNS (reading_ts)`, with one partition per UTC day plus a catch-all:

```text
p20261209  VALUES LESS THAN ('2026-12-10 00:00:00')
p20261210  VALUES LESS THAN ('2026-12-11 00:00:00')   <- today
p20261211  VALUES LESS THAN ('2026-12-12 00:00:00')
p20261212  VALUES LESS THAN ('2026-12-13 00:00:00')
p20261213  VALUES LESS THAN ('2026-12-14 00:00:00')   <- today + 3
p_future   VALUES LESS THAN (MAXVALUE)
```

`PartitionMaintainer` in the ingest worker runs at startup and then every hour at minute 7 UTC:

- **Create.** It keeps partitions ready 3 days ahead by splitting new days out of `p_future` with `REORGANIZE PARTITION`. `p_future` is normally empty, so this is cheap. If the worker was down for days, the next new partition simply starts after the newest existing one.
- **Drop.** Partitions older than the retention period are removed with `DROP PARTITION`, a metadata operation instead of a slow row-by-row `DELETE`.
- **Lock.** A MySQL named lock (`GET_LOCK('electrosave.partition-maintenance', 0)`) means only one worker alters the table when several run.

Keep `INGEST_MAX_LATENESS` (7 days) below `READINGS_RETENTION_DAYS` (30). Otherwise a late reading could target a partition that has already been dropped.

## Message format

The same JSON travels over MQTT and Kafka. This is `Reading` in the `common` module.

```json
{
  "deviceId": "meter-0007",
  "ts": "2026-12-10T03:58:04.858Z",
  "powerW": 1185.965,
  "energyWh": 0.659
}
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `deviceId` | string | No on MQTT, yes on Kafka | On MQTT, the topic decides the device. If present, `deviceId` must match the topic, or the message is dead-lettered. The bridge always fills it in before forwarding. |
| `ts` | ISO-8601 instant | Yes | When the reading was taken. Stored to the millisecond. |
| `powerW` | number | Yes | Instantaneous power in watts. Finite, ≥ 0. |
| `energyWh` | number | Yes | Energy since the previous reading in watt-hours. Finite, ≥ 0. |

Numeric fields are boxed in Java, so a missing field becomes `null` and is rejected, instead of silently becoming `0`. Unknown fields are ignored and dropped when the bridge re-serializes the message.

### Validation rules

| Reason (`x-error`) | Checked by | Meaning |
|---|---|---|
| `invalid_topic:<topic>` | mqtt-bridge | Topic isn't `electrosave/devices/{valid id}/readings` |
| `unparseable_json` | both | Payload isn't valid JSON for a `Reading` |
| `empty_payload` | both | Payload is empty or `null` |
| `device_id_mismatch` | mqtt-bridge | Payload `deviceId` differs from the topic's device |
| `reserialize_failed` | mqtt-bridge | Couldn't re-serialize the reading (shouldn't happen) |
| `invalid_device_id` | ingest-worker | Device id missing or not matching `^[A-Za-z0-9._-]{1,64}$` |
| `key_device_mismatch` | ingest-worker | Kafka record key differs from the payload's `deviceId` |
| `missing_ts` | ingest-worker | No timestamp |
| `ts_in_future` | ingest-worker | More than 5 minutes ahead of the worker's clock (device clock drift) |
| `ts_too_old` | ingest-worker | More than 7 days old (`INGEST_MAX_LATENESS`) |
| `invalid_power` | ingest-worker | `powerW` missing, negative, NaN, or infinite |
| `invalid_energy` | ingest-worker | `energyWh` missing, negative, NaN, or infinite |

## MQTT

| Topic | Direction | QoS | Notes |
|---|---|---|---|
| `electrosave/devices/{deviceId}/readings` | device → broker | 1 | One topic per device, so a broker ACL can limit each device to its own topic |
| `electrosave/devices/+/readings` | bridge subscription | 1 | Fixed client id `electrosave-bridge`, `cleanSession=false`, manual acks |

## Kafka

| Topic | Partitions | Key | Value | Created by |
|---|---|---|---|---|
| `electrosave.readings` | 6 (`READINGS_PARTITIONS`) | `deviceId` | `Reading` JSON | mqtt-bridge (`KafkaTopicsConfig`) |
| `electrosave.readings.dlt` | 1 | `deviceId` (null for an invalid topic) | Original payload, byte for byte | mqtt-bridge and ingest-worker |

Automatic topic creation is off on the broker, so topics exist only as declared. Replication factor is 1 (single dev broker). In production use 3 with `min.insync.replicas=2`.

Dead-letter headers:

| Header | Set by | Value |
|---|---|---|
| `x-error` | both | A reason from the [validation table](#validation-rules) |
| `x-source` | both | `mqtt-bridge` or `ingest-worker` |
| `x-mqtt-topic` | mqtt-bridge | The MQTT topic the message arrived on |
| `x-origin` | ingest-worker | Source record as `topic/partition@offset`, e.g. `electrosave.readings/1@146` |

Real examples from the development stack:

```text
x-error:unparseable_json,x-source:mqtt-bridge,x-mqtt-topic:electrosave/devices/meter-0019/readings   {"deviceId":"meter-0019","ts":
x-error:invalid_power,x-source:ingest-worker,x-origin:electrosave.readings/1@146   {"deviceId":"meter-0023","ts":"2026-12-10T03:43:14.846Z","powerW":-42.0,"energyWh":0.1}
x-error:ts_in_future,x-source:ingest-worker,x-origin:electrosave.readings/0@250    {"deviceId":"meter-0041","ts":"2026-12-10T05:43:22.847Z","powerW":10.0,"energyWh":0.1}
```

## Redis

Key layout is defined once in `RedisKeys` (in `common`), because the ingest worker writes keys the API reads.

| Key | Value | TTL | Written by | Removed by |
|---|---|---|---|---|
| `es:device:{deviceId}:latest` | `DeviceLatest` JSON: `{"deviceId","lastSeen","powerW","energyWh"}` | 1 h | ingest-worker after every batch (write-through, read back from MySQL). Also read-api on a miss. | TTL, LRU |
| `es:device:{deviceId}:usage:{yyyy-MM-dd}` | JSON array of hourly buckets for one UTC day (the `/usage/hourly` response) | 5 min for today, 6 h for earlier days, ±10% jitter | read-api on a miss (cache-aside) | ingest-worker deletes it when that day gets data. Also TTL and LRU. |

Redis runs with `maxmemory 256mb`, `allkeys-lru`, and no persistence. Every key can be rebuilt from MySQL, so a restart or eviction costs only cache misses.
