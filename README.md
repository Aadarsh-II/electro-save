# Electro-Save

IoT energy telemetry pipeline. Smart meters publish readings over MQTT. Readings are buffered in Kafka, written to MySQL in idempotent batches, and served to dashboards through a Redis-backed read API.

```mermaid
flowchart LR
    meters["Smart meters"] -- "MQTT, QoS 1" --> mosq["Mosquitto"]
    mosq --> bridge["mqtt-bridge"]
    bridge -- "acks=all" --> kafka[["Kafka: electrosave.readings<br/>6 partitions, key = device id"]]
    bridge -- "bad shape" --> dlt[["dead-letter topic"]]
    kafka --> worker["ingest-worker<br/>batch consumer"]
    worker -- "invalid values" --> dlt
    worker -- "one transaction per batch" --> mysql[("MySQL<br/>daily partitions")]
    worker -- "after commit: write latest,<br/>evict changed days" --> redis[("Redis")]
    clients["Dashboards"] -- "HTTP" --> api["read-api<br/>read-only DB user"]
    api -- "hit" --> redis
    api -. "miss" .-> mysql

    classDef svc fill:#dae8fc,stroke:#6c8ebf,color:#000
    classDef msg fill:#ffe6cc,stroke:#d79b00,color:#000
    classDef store fill:#d5e8d4,stroke:#82b366,color:#000
    classDef bad fill:#f8cecc,stroke:#b85450,color:#000
    classDef ext fill:#f5f5f5,stroke:#666666,color:#000
    class bridge,worker,api svc
    class mosq,kafka msg
    class mysql,redis store
    class dlt bad
    class meters,clients ext
```

| Module | Role |
|---|---|
| `common` | Shared `Reading` model, topic names, Redis key layout |
| `mqtt-bridge` | MQTT → Kafka. Acks MQTT only after Kafka confirms the write (at-least-once) |
| `ingest-worker` | Kafka batch consumer. Validates, dedupes, writes MySQL, refreshes Redis, maintains partitions, owns the schema (Flyway) |
| `read-api` | REST API for dashboards. Cache-aside reads with TTL jitter and single-flight loading |
| `device-simulator` | Fake smart-meter fleet that also sends duplicates, late readings and malformed messages |

## Documentation

| Document | Contents |
|---|---|
| [Architecture](docs/architecture.md) | Components, write and read paths, guarantees, failure modes, design trade-offs |
| [Data model](docs/data-model.md) | MySQL schema and partitions, message format, topics, Redis keys |
| [API reference](docs/api.md) | Endpoints, parameters, responses, errors |
| [Operations](docs/operations.md) | Configuration, metrics, lag, dead letters, scaling, troubleshooting |
| [docs/architecture.drawio](docs/architecture.drawio) | Editable diagrams: system, write path, read path, data model. Open in [diagrams.net](https://app.diagrams.net) or VS Code. |

## Run it

Needs Docker only (no local JDK or Maven). Everything builds inside containers.

```bash
docker compose up -d --build
```

```bash
./scripts/smoke-test.sh
```

```bash
docker compose down -v
```

`down -v` also deletes the MySQL and broker volumes. Drop `-v` to keep the data.

Host ports: read API `8080`, ingest worker actuator `8081`, MySQL `3307`, Redis `6380`, Kafka `9094`, MQTT `1883`. Settings and dev credentials are in `.env.example`. Copy it to `.env` to override them.

Run unit tests without a local JDK:

```bash
docker run --rm -v "$PWD":/src -v electrosave-m2:/root/.m2 -w /src maven:3.9-eclipse-temurin-21 mvn -B test
```

## API

| Endpoint | Notes |
|---|---|
| `GET /api/devices?limit=50&after=<id>` | Device list with current state, keyset pagination |
| `GET /api/devices/{id}/latest` | Current state. Normally a Redis hit (`X-Cache` header) |
| `GET /api/devices/{id}/usage/hourly?date=YYYY-MM-DD` | Hourly buckets for one UTC day (default today) |
| `GET /api/devices/{id}/usage/daily?from=&to=` | Daily totals, up to 31 days (default last 7) |

Full parameters, responses and errors are in [docs/api.md](docs/api.md). Ingest metrics are at `GET :8081/actuator/metrics/electrosave.ingest.*`; see [docs/operations.md](docs/operations.md#metrics).

## Design decisions

The short version. The reasoning, trade-offs and failure modes are in [docs/architecture.md](docs/architecture.md).

**Buffer between devices and the database.** Devices publish to MQTT, and the bridge forwards to Kafka keyed by `device_id`. Bursts and deploys build up as consumer lag instead of dropped readings. Each device's readings stay in order within a partition, and data can be replayed. The bridge sends the MQTT ack only after Kafka's `acks=all` confirmation. The broker session is persistent, so a crashed bridge gets the un-acked messages redelivered.

**One transaction per batch, not per reading.** Each Kafka poll (up to 500 records, or 500 ms) becomes three statements in one READ COMMITTED transaction (`ReadingsWriter`):
1. A multi-row `INSERT IGNORE` into `readings`.
2. A multi-row "newer wins" upsert of `device_state`.
3. An `INSERT ... SELECT` that recomputes every hourly rollup the batch touched.

Offsets are committed after the database commit, so a crash replays the batch.

**Idempotent by construction.** `(device_id, reading_ts)` is the primary key, so device retries, MQTT redelivery and Kafka replays are no-ops. Rollups are recomputed from the raw rows, never incremented, so duplicates and late data can't double-count. `device_state` only moves forward in time.

**Bad data is parked, not dropped.** Malformed or out-of-range messages go to `electrosave.readings.dlt`, with the reason in the `x-error` header. Infrastructure errors such as MySQL being down are retried with backoff and never skipped.

**Partitioned raw data.** `readings` is RANGE-partitioned by day (`PartitionMaintainer`). Retention is `DROP PARTITION` (metadata only) instead of a slow `DELETE`. Dashboards read the small `usage_hourly` table, not raw rows.

**A cache with a defined job.**
- **Latest state** is written through by the ingest worker after each commit, read back from MySQL so a late reading can't regress it.
- **Hourly series** are cached per device per day with TTL jitter. The ingest worker evicts a day's key when that day changes.
- **Cache misses** for the same key are coalesced, so a hot key expiring can't stampede MySQL.
- **Redis is optional.** If it fails, reads fall back to MySQL and ingestion continues.

**Reads isolated from writes.** The read API is its own service with its own connection pool and a SELECT-only MySQL user. A write burst can't starve the dashboards, and the API can't modify data.

## Verified behaviour

`scripts/smoke-test.sh` checks the following against the running stack:
- Every hourly rollup equals the sum of its raw readings, including after a full replay of the Kafka topic (about 1,750 redelivered readings, all dropped as duplicates).
- `device_state` matches the newest reading per device.
- Duplicate and invalid counts reconcile with what the simulator injected, and dead letters carry their reason.
- `latest` is a Redis hit. Hourly usage goes MISS then HIT. Bad ids return 400, unknown devices 404.
- The read-only DB user is denied writes.
- Daily partitions exist and consumer lag is zero.

Manual resilience check: with `ingest-worker` stopped for 20 s, about 590 readings built up as Kafka lag. After restart it caught up to zero lag, and the rollups stayed consistent.

## Not done yet

- Device authentication: MQTT credentials or mTLS, with an ACL per device topic. The broker currently allows anonymous clients (dev only).
- Integration tests with Testcontainers. Today's tests are unit tests plus the smoke script.
- Prometheus/Grafana dashboards. Consumer lag should be the primary alert.
- Daily or monthly rollups once ranges get long. Raw readings to a time-series store if volume outgrows MySQL.
- Flyway logs a warning that MySQL 8.4 is newer than its tested range. Upgrade Flyway when Boot's managed version supports it.
