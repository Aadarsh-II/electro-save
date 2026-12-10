# Architecture

Electro-Save collects readings from smart meters and serves current state and usage history to dashboards. The design has four goals:

1. **Never lose an accepted reading.** Surviving restarts, deploys, and short outages of any component.
2. **Never double-count.** Devices retry, MQTT redelivers, Kafka replays. Totals must still be exact.
3. **Fast dashboard reads** that don't compete with ingestion for the database.
4. **Bad data is visible, not silently dropped.**

The editable diagrams are in [`architecture.drawio`](architecture.drawio) (four pages: system, write path, read path, data model). The Mermaid diagrams below show the same thing and render on GitHub.

## System overview

```mermaid
flowchart LR
    subgraph devices["Devices"]
        meters["Smart meters"]
        sim["device-simulator<br/>(dev only)"]
    end
    subgraph edge["MQTT edge"]
        mosq["Mosquitto<br/>MQTT broker"]
        bridge["mqtt-bridge"]
    end
    subgraph log["Kafka (KRaft)"]
        readings[["electrosave.readings<br/>6 partitions, key = device id"]]
        dlt[["electrosave.readings.dlt"]]
    end
    worker["ingest-worker<br/>batch consumer"]
    subgraph storage["Storage"]
        mysql[("MySQL 8.4<br/>readings, usage_hourly, device_state")]
        redis[("Redis 7<br/>latest state, per-day usage")]
    end
    api["read-api"]
    clients["Dashboards / clients"]

    meters -- "publish, QoS 1" --> mosq
    sim -.-> mosq
    mosq -- "persistent session" --> bridge
    bridge -- "acks=all" --> readings
    bridge -- "bad shape" --> dlt
    readings -- "poll up to 500 / 500 ms" --> worker
    worker -- "invalid values" --> dlt
    worker -- "one transaction per batch" --> mysql
    worker -- "after commit" --> redis
    clients -- "HTTP GET" --> api
    api -- "1. GET" --> redis
    api -. "2. on miss: SELECT" .-> mysql

    classDef svc fill:#dae8fc,stroke:#6c8ebf,color:#000
    classDef msg fill:#ffe6cc,stroke:#d79b00,color:#000
    classDef store fill:#d5e8d4,stroke:#82b366,color:#000
    classDef bad fill:#f8cecc,stroke:#b85450,color:#000
    classDef ext fill:#f5f5f5,stroke:#666666,color:#000
    class bridge,worker,api,sim svc
    class mosq,readings msg
    class mysql,redis store
    class dlt bad
    class meters,clients ext
```

## Components

| Component | Technology | Responsibility | Scales by |
|---|---|---|---|
| Mosquitto | Eclipse Mosquitto 2.0 | MQTT broker for devices. Persists sessions so QoS 1 messages wait for the bridge. | One broker (dev). Clustered broker or managed IoT service in production. |
| `mqtt-bridge` | Spring Boot, Paho MQTT | Subscribes to `electrosave/devices/+/readings` and forwards each message to Kafka. It acks MQTT only after Kafka acks. Checks message shape only. | One instance per persistent session (fixed client id). Shared subscriptions would allow more. |
| Kafka | Apache Kafka 3.9 (KRaft) | Durable buffer between devices and the database. Keyed by device id, so each device's readings stay ordered and can be replayed. | Partitions (6 today) |
| `ingest-worker` | Spring Boot, Spring Kafka, JDBC, Flyway | Batch consumer. Validates, dedupes, and writes MySQL in one transaction per batch. Refreshes Redis, maintains partitions, and owns the schema. | Consumers in the `ingest-worker` group, up to the partition count |
| MySQL | MySQL 8.4 (InnoDB) | Source of truth: raw readings (partitioned by day), hourly rollups, latest state per device. | Vertical, then read replicas for `read-api` |
| Redis | Redis 7.4 | Disposable cache: latest state per device and hourly usage per device per day. 256 MB, LRU. | Vertical, or Redis Cluster |
| `read-api` | Spring Boot, JDBC, Spring Data Redis | REST API for dashboards. Cache-aside with request coalescing. Connects as a SELECT-only MySQL user with its own connection pool. | Stateless, so add instances |
| `device-simulator` | Spring Boot, Paho MQTT | Development only. 50 fake meters every 2 s. Also sends duplicates, late readings, and malformed messages. | n/a |
| `common` | Java library | `Reading` model, topic names, Redis key layout, device id rules shared by every service. | n/a |

## Write path

```mermaid
sequenceDiagram
    autonumber
    participant D as Device
    participant M as Mosquitto
    participant B as mqtt-bridge
    participant K as Kafka
    participant W as ingest-worker
    participant DB as MySQL
    participant R as Redis

    D->>M: PUBLISH QoS 1 to electrosave/devices/meter-0007/readings
    M->>B: deliver (persistent session, manual ack)
    B->>B: device id from topic, parse JSON
    alt bad shape
        B->>K: send to electrosave.readings.dlt with x-error
    else ok
        B->>K: send to electrosave.readings, key = device id
    end
    K-->>B: ack (acks=all)
    B-->>M: PUBACK
    W->>K: poll (up to 500 records or 500 ms)
    W->>W: validate, dedupe, sort by device and time
    W->>K: rejected records to the DLT, wait for acks
    rect rgb(235, 242, 255)
    Note over W,DB: one READ COMMITTED transaction
    W->>DB: INSERT IGNORE INTO readings (multi-row)
    W->>DB: upsert device_state, newer reading wins
    W->>DB: recompute every touched usage_hourly row
    W->>DB: COMMIT
    end
    W->>DB: re-read device_state for touched devices
    W->>R: pipeline: SETEX latest, DEL touched day keys
    W->>K: commit offsets
```

Step by step:

1. **Device to broker.** A meter publishes JSON to `electrosave/devices/{deviceId}/readings` with QoS 1.
2. **Broker to bridge.** The bridge connects with a fixed client id and `cleanSession=false`, so the broker queues messages while the bridge is down (up to 100,000).
3. **Bridge routing** (`MessageRouter`). The device id comes from the topic, because in production the broker ACL is what proves which device is publishing. A payload claiming a different device is dead-lettered. Only the message's shape is checked here.
4. **Bridge to Kafka.** The record is keyed by device id. The idempotent producer uses `acks=all` and lz4. The bridge acks the message to Mosquitto from the Kafka send callback, so Mosquitto keeps the message until Kafka has it.
5. **Batching.** The worker polls up to 500 records, waiting up to 500 ms for 64 KB to accumulate. Three consumer threads share the six partitions.
6. **Planning** (`BatchPlanner`, no I/O). Parse and validate each record (rules are in [data-model.md](data-model.md#validation-rules)). Truncate timestamps to milliseconds to match `DATETIME(3)`. Drop in-batch duplicates. Sort by device and time so every transaction takes row locks in the same order.
7. **Dead letters** (`DeadLetterPublisher`). Rejected records go to `electrosave.readings.dlt` with the reason in the `x-error` header. The worker waits for those sends before writing, so a bad record is parked before its offset can be committed.
8. **One transaction** (`ReadingsWriter`, READ COMMITTED):
   - `INSERT IGNORE` the readings in multi-row statements. The primary key `(device_id, reading_ts)` turns any repeat into a no-op, and the affected-row count says how many were new.
   - Upsert `device_state` with a row alias. Power and energy change only if the incoming reading is newer. `last_seen` is assigned last, because MySQL evaluates `ON DUPLICATE KEY UPDATE` assignments left to right.
   - Recompute each touched `(device, hour)` rollup from the raw rows with `INSERT … SELECT … ON DUPLICATE KEY UPDATE`.
9. **Cache refresh** (`CacheRefresher`, after commit). Re-read the committed `device_state` rows and write them to Redis, then delete the cached usage key for every day the batch touched. All in one pipeline. Failures are logged and counted, never thrown.
10. **Offsets.** The listener returns and the container commits the batch's offsets (`AckMode.BATCH`). A crash anywhere before this point replays the whole batch, and steps 6 to 9 are safe to repeat.

## Read path

```mermaid
sequenceDiagram
    participant C as Client
    participant A as read-api
    participant R as Redis
    participant DB as MySQL, SELECT-only user

    C->>A: GET /api/devices/meter-0007/usage/hourly?date=2026-12-10
    A->>A: validate device id, else 400
    A->>R: GET es:device:meter-0007:usage:2026-12-10
    alt hit
        R-->>A: JSON
        A-->>C: 200 with X-Cache HIT
    else miss, or Redis unavailable
        A->>A: single-flight: first caller per key loads, others wait for it
        A->>DB: SELECT from usage_hourly for that UTC day
        DB-->>A: rows
        A->>R: SET key with TTL plus or minus 10 percent (errors ignored)
        A-->>C: 200 with X-Cache MISS
    end
```

- **Latest state** is almost always a hit, because the ingest worker writes it through after every batch. On a miss (eviction, new instance, Redis restart) it falls back to MySQL like any other key.
- **Hourly usage** is cached per device per UTC day. The worker deletes a day's key whenever that day gets new data, so TTLs (5 min for today, 6 h for earlier days) only bound staleness if an eviction is missed.
- **Daily totals** are summed from the per-day hourly entries, so they share the hourly cache instead of adding keys of their own.
- **Request coalescing** (`SingleFlight`): when a popular key expires, concurrent misses on one instance share a single MySQL query. TTL jitter keeps keys written together from expiring together across instances.
- **Redis is an optimisation, not a dependency.** Read and write errors fall through to MySQL.

## Delivery guarantees

| Hop | Guarantee | Mechanism |
|---|---|---|
| Device → Mosquitto | At-least-once | MQTT QoS 1. Devices retry until PUBACK. |
| Mosquitto → Kafka | At-least-once | Persistent session, manual acks, PUBACK only after Kafka `acks=all` |
| Kafka → MySQL | At-least-once delivery, effectively-once result | Offsets committed after the DB commit. Idempotent writes absorb replays. |
| MySQL → Redis | Best effort, self-healing | Written after commit, read back from MySQL. TTLs bound staleness. |

Why replays are safe:

- **`readings`**: the primary key `(device_id, reading_ts)` is the idempotency key, and `INSERT IGNORE` skips existing rows.
- **`usage_hourly`**: recomputed from raw rows, never incremented (`total = total + x`). Running it twice gives the same answer, and late readings are folded in correctly.
- **`device_state`**: newer wins on `last_seen`, so an old or replayed reading can't move it backwards.

This was tested by consuming the whole topic again under a new consumer group. About 1,750 redelivered readings were all dropped as duplicates, and every hourly rollup still equalled the sum of its raw rows.

## Failure modes

| Failure | What happens | Data lost? |
|---|---|---|
| `mqtt-bridge` down | Mosquitto queues QoS 1 messages for the bridge's persistent session (up to 100,000). They are delivered on reconnect. | No. Some may arrive twice, which is absorbed downstream. |
| Kafka down, under about 2 min | The producer retries within its delivery timeout. MQTT acks are delayed. | No |
| Kafka down, longer | Sends fail and those MQTT messages stay un-acked. See [known limitations](#known-limitations). | No, but the bridge needs a reconnect |
| `ingest-worker` down or crashing mid-batch | Readings build up in Kafka as consumer lag. On restart the uncommitted batch is replayed. | No. Tested: 586 lag after 20 s stopped, back to 0 after restart, rollups consistent. |
| MySQL down, deadlock, or timeout | The transaction rolls back. `DefaultErrorHandler` retries the same batch with exponential backoff (0.5 s doubling to a 30 s cap, no limit) and pauses the consumer between attempts. Lag grows. | No |
| Redis down | Ingest counts `electrosave.ingest.cache.failures` and carries on. The API serves from MySQL and returns `X-Cache: MISS`. | No |
| Malformed or out-of-range message | Goes to `electrosave.readings.dlt` with the reason. The rest of the batch proceeds. | Parked, not lost |
| Device sends the same reading twice | `INSERT IGNORE` drops the repeat. Counted in `electrosave.ingest.duplicates`. | n/a |
| Late reading, up to 7 days old | Inserted. Its hour is recomputed and that day's cache key is evicted. `device_state` is unchanged if it's older than `last_seen`. | n/a |
| Device clock ahead by over 5 min | Rejected as `ts_in_future` | Parked |
| `read-api` instance down | Stateless. Other instances serve. | n/a |

## Design decisions and trade-offs

**Kafka between MQTT and the database.** Devices never wait on MySQL. Bursts, deploys, and database maintenance become consumer lag instead of dropped readings, and the log can be replayed to rebuild state. *Cost:* one more system to operate. A single-node broker with replication factor 1 is fine for development only.

**Batch transactions, not one per reading.** A full poll of 500 readings becomes three statements and one commit, where per-reading transactions would take 1,500 statements and 500 commits. *Cost:* up to about 500 ms of extra latency before a reading is visible, and a failure retries the whole batch. Idempotent writes make that safe.

**Recompute rollups instead of incrementing them.** Incrementing is cheaper but breaks under duplicates, replays, and late data. Recomputing reads the hour's raw rows: up to 1,800 per device-hour at one reading per 2 s, a primary-key range scan. *Cost:* more reads per batch, still small. If intervals get much shorter, keep partial sums per batch, or use a stream processor.

**READ COMMITTED for the write transaction.** Under the default REPEATABLE READ, the `INSERT … SELECT` takes gap locks on `readings`, so consumers writing neighbouring devices block and deadlock each other. READ COMMITTED avoids gap locks. Sorting each batch by device and time keeps row-lock order consistent.

**Daily partitions on `readings`.** Retention is `ALTER TABLE … DROP PARTITION`, a metadata operation instead of a multi-million-row `DELETE`. Time-bounded queries prune to the partitions they need. *Cost:* the partition column must be part of every unique key (it already is in the primary key), and InnoDB doesn't support foreign keys on partitioned tables. Integrity comes from the single writer instead. Raw readings are kept 30 days. Rollups are kept indefinitely.

**A cache with defined ownership.** The ingest worker owns cache freshness: it writes through the latest state and evicts changed days. The API owns cache fills (cache-aside with jitter and single-flight). TTLs are a safety net, not the consistency mechanism. Latest state is re-read from MySQL after commit, so a late reading can't push an older state into Redis.

**Reads isolated from writes.** `read-api` is a separate service with its own connection pool and a SELECT-only MySQL user. A write burst can't starve dashboard connections, and a bug in the API can't modify data. Next step: point it at a read replica.

**Device identity from the topic.** The MQTT topic is what broker ACLs can enforce per device, so the bridge trusts the topic over the payload and dead-letters mismatches.

**Validation split across the trust boundary.** The bridge checks shape: topic, JSON, device id match. The worker checks values: timestamp window, non-negative finite numbers. That's because Kafka is a boundary of its own. Anything that can produce to the topic is validated again before it reaches MySQL.

**Block on infrastructure errors, skip only bad data.** Bad data is identified up front and dead-lettered. Anything that fails after that is infrastructure trouble, so the worker retries indefinitely rather than skipping readings. *Cost:* a stuck partition shows up as growing lag, which must be alerted on (see [operations.md](operations.md#what-to-alert-on)).

## Scaling

- **Ingest throughput** is bounded by partitions × per-batch cost. With 6 partitions, at most 6 consumer threads in the `ingest-worker` group do work. Today that's 1 instance × 3 threads. Add instances or raise `INGEST_CONCURRENCY` up to 6, then add partitions. Ingestion doesn't depend on cross-partition order (newer wins, recomputed rollups), so increasing partitions is safe.
- **MySQL** is the shared bottleneck for writes. Multi-row statements and one commit per batch keep the per-reading cost low. Beyond one primary, the options are sharding by device id or moving raw readings to a time-series store, with MySQL keeping rollups and state.
- **Reads** scale horizontally. Coalescing is per instance, and jitter spreads expiries across instances.

## Known limitations

- **Long Kafka outages leave the bridge waiting for a reconnect.** If a send fails after the producer's delivery timeout (about 2 min by default), the bridge leaves that MQTT message un-acked. MQTT 3.1.1 brokers redeliver un-acked messages only when the session reconnects. Mosquitto also stops sending more once 20 messages are in flight unacknowledged. Restarting the bridge recovers everything, because the messages are still queued in the broker. A fix is to have the bridge drop and re-establish its MQTT connection after a Kafka failure. This comes from reading the code and MQTT semantics. It hasn't been tested.
- **A deterministic SQL error on a valid-looking record would block its partition.** Validation is meant to make this impossible, and growing lag would expose it.
- **No device authentication yet.** The development broker allows anonymous clients. Production needs per-device credentials or mTLS, plus an ACL limiting each device to its own topic.
- **Single-node Kafka, MySQL, and Redis** with no replication. These are development settings.
- **Tests:** unit tests for all the pure logic, plus `scripts/smoke-test.sh` against the running stack. No Testcontainers integration tests yet.
