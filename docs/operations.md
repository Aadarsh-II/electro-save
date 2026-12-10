# Operations

How to run, configure, observe, and troubleshoot Electro-Save. Everything runs in Docker. No local JDK or Maven is needed.

## Run

```bash
docker compose up -d --build
```

```bash
./scripts/smoke-test.sh
```

```bash
docker compose down
```

```bash
docker compose down -v
```

`down` stops the stack and keeps data. `down -v` also deletes the MySQL and Mosquitto volumes, so you start from an empty database.

Startup order is enforced by health checks: MySQL, Redis, Kafka, and Mosquitto first, then `mqtt-bridge` and `ingest-worker`. `ingest-worker` runs the Flyway migrations, `read-api` waits for it to be healthy, and the simulator starts once the bridge is up. The first build takes a few minutes while Maven downloads dependencies. Later builds reuse a BuildKit cache.

Rebuild and restart one service after a code change:

```bash
docker compose up -d --build ingest-worker
```

### Host ports

| Port | Service |
|---|---|
| 8080 | read-api |
| 8081 | ingest-worker (actuator only) |
| 3307 | MySQL |
| 6380 | Redis |
| 9094 | Kafka (external listener; containers use `kafka:9092`) |
| 1883 | Mosquitto |

The ports are offset from the defaults (3306, 6379) so they don't clash with a local MySQL or Redis.

## Configuration

Copy `.env.example` to `.env` to override the Compose defaults. The values in it are for local development only.

| Variable | Default | Service | Meaning |
|---|---|---|---|
| `MYSQL_ROOT_PASSWORD` | `root-dev-only` | mysql | Root password, used only by the smoke test and init script |
| `MYSQL_USER` / `MYSQL_PASSWORD` | `electrosave` / `electrosave-dev` | mysql, ingest-worker | Read-write user: inserts and migrations |
| `MYSQL_RO_USER` / `MYSQL_RO_PASSWORD` | `electrosave_ro` / `electrosave-ro-dev` | mysql, read-api | SELECT-only user, created by `config/mysql/init/01-users.sh` |
| `SIM_DEVICES` | `50` | device-simulator | Number of fake meters |
| `SIM_INTERVAL` | `2s` | device-simulator | Time between readings per meter |
| `INGEST_CONCURRENCY` | `3` | ingest-worker | Consumer threads. Keep it at or below the partition count (6). |

The services read further variables that Compose doesn't set. To change one, add it to that service's `environment:` block in `docker-compose.yml`.

| Variable | Default | Service | Meaning |
|---|---|---|---|
| `INGEST_MAX_POLL_RECORDS` | `500` | ingest-worker | Maximum batch size |
| `INGEST_DB_POOL` | `5` | ingest-worker | Hikari pool size. Needs at least concurrency + 2 (cache read-back and partition maintenance). |
| `INGEST_MAX_LATENESS` | `7d` | ingest-worker | Older readings are dead-lettered as `ts_too_old`. Keep it below retention. |
| `READINGS_RETENTION_DAYS` | `30` | ingest-worker | Raw-reading partitions older than this are dropped. Rollups are kept. |
| `READ_API_DB_POOL` | `10` | read-api | Hikari pool size for reads |
| `READINGS_PARTITIONS` | `6` | mqtt-bridge | Partitions when the bridge creates the readings topic. It doesn't change an existing topic. |
| `MQTT_CLIENT_ID` | `electrosave-bridge` | mqtt-bridge | Must stay fixed. The broker queues messages for the bridge under this id. |
| `SIM_DUPLICATE_RATE` / `SIM_LATE_RATE` / `SIM_INVALID_RATE` | `0.03` / `0.02` / `0.005` | device-simulator | Share of duplicate, late, and malformed messages |

Any `electrosave.*` property can also be set through Spring Boot's relaxed binding: upper-case it, replace dots with underscores, and drop the dashes. For example, `ELECTROSAVE_CACHE_TODAYTTL=2m` sets `electrosave.cache.today-ttl`. Useful ones:

| Property | Default | Service |
|---|---|---|
| `electrosave.cache.today-ttl` | `5m` | read-api |
| `electrosave.cache.past-ttl` | `6h` | read-api |
| `electrosave.cache.latest-ttl` | `1h` | read-api |
| `electrosave.cache.jitter` | `0.1` | read-api |
| `electrosave.ingest.max-future-skew` | `5m` | ingest-worker |
| `electrosave.ingest.latest-ttl` | `1h` | ingest-worker |
| `electrosave.partitions.days-ahead` | `3` | ingest-worker |
| `electrosave.partitions.cron` | `0 7 * * * *` (UTC) | ingest-worker |
| `electrosave.stats-interval` | `30s` | ingest-worker, mqtt-bridge |

## Health and logs

```bash
docker compose ps
```

```bash
docker compose logs -f ingest-worker
```

Every 30 seconds each service logs a stats line. Watching those is the quickest way to see the pipeline working:

```text
bridge stats: forwarded=… dead_lettered=… kafka_failures=…
ingest stats: received=… inserted=… duplicates_dropped=… rejected=… batches=… mean_batch_ms=… max_batch_ms=… cache_failures=…
sim stats: published=… (duplicates=… late=… invalid=…)
```

The simulator logs every 10 seconds instead.

## Metrics

The ingest worker publishes Micrometer meters at `http://localhost:8081/actuator/metrics/{name}`:

| Metric | Type | Meaning |
|---|---|---|
| `electrosave.ingest.received` | counter | Kafka records consumed |
| `electrosave.ingest.inserted` | counter | New rows inserted into `readings` |
| `electrosave.ingest.duplicates` | counter | Readings dropped as duplicates, within a batch or already in MySQL |
| `electrosave.ingest.rejected` | counter | Records sent to the dead-letter topic |
| `electrosave.ingest.cache.failures` | counter | Failed Redis refreshes after a commit |
| `electrosave.ingest.batch` | timer | Time per batch, end to end |

```bash
curl -s localhost:8081/actuator/metrics/electrosave.ingest.inserted
```

Spring Kafka, Hikari, and JVM meters are exposed as well, e.g. `hikaricp.connections.active`.

### What to alert on

These are recommended thresholds. They aren't wired to an alerting system yet.

1. **Consumer lag on `ingest-worker`**, the primary signal. Lag that keeps growing means ingestion is stuck (the worker retries database errors indefinitely) or can't keep up.
2. **`electrosave.ingest.rejected` rate**: a jump usually means a firmware or clock problem on a group of devices.
3. **`electrosave.ingest.cache.failures` above zero**: Redis is unreachable. Dashboards still work but load MySQL.
4. **`kafka_failures` in the bridge log**: see the [known limitation](architecture.md#known-limitations). Restart the bridge after a long Kafka outage.
5. **`electrosave.ingest.batch` max** rising: MySQL is getting slower (locks, I/O).

## Consumer lag

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ingest-worker
```

The `LAG` column is the number of readings in Kafka not yet committed to MySQL. It should hover near zero. After a worker outage it grows and then drains: in testing, 20 s of downtime built 586 readings of lag, which drained back to zero after the restart.

## Dead letters

Inspect dead letters with their headers:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic electrosave.readings.dlt --from-beginning --property print.headers=true --property print.key=true --timeout-ms 5000
```

Count them:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic electrosave.readings.dlt
```

The `x-error` header gives the reason (codes are in [data-model.md](data-model.md#validation-rules)). `x-origin` points to the source record, and `x-mqtt-topic` to the MQTT topic. There's no automated replay. To recover records, fix the cause, then republish the corrected payloads to `electrosave.readings`, keyed by device id. Replays are safe because ingestion is idempotent.

## Database

Open a MySQL shell as root:

```bash
docker compose exec mysql mysql -uroot -proot-dev-only electrosave
```

Check partitions and their approximate row counts:

```sql
SELECT PARTITION_NAME, TABLE_ROWS
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA = 'electrosave' AND TABLE_NAME = 'readings'
ORDER BY PARTITION_ORDINAL_POSITION;
```

Partition maintenance runs at startup and every hour at minute 7 UTC (see [data-model.md](data-model.md#partitioning-of-readings)). To run it right away, restart the ingest worker. Failures are logged as `Partition maintenance failed` and retried on the next run. `p_future` keeps accepting rows in the meantime, so ingestion isn't affected.

Schema changes go in a new Flyway migration under `ingest-worker/src/main/resources/db/migration` (`V2__….sql`). Never edit `V1`. The ingest worker applies migrations at startup. Flyway logs that MySQL 8.4 is newer than its tested range. That's harmless, and it goes away with a newer Flyway release.

## Redis

Open a Redis shell:

```bash
docker compose exec redis redis-cli
```

From that shell, inspect one device's keys:

```text
KEYS es:device:meter-0007:*
TTL es:device:meter-0007:latest
```

Use `KEYS` only on development data. In production use `SCAN`. Flushing Redis is always safe: every key is rebuilt from MySQL on the next read or the next ingest batch.

## Scaling

- **More ingest throughput:** raise `INGEST_CONCURRENCY` up to the partition count, or run more `ingest-worker` instances in the same consumer group. To scale with Compose, first remove the fixed `8081:8081` host port, since replicas can't share it. Then:

  ```bash
  docker compose up -d --scale ingest-worker=2
  ```

- **More partitions:**

  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic electrosave.readings --partitions 12
  ```

  Adding partitions remaps some devices to new partitions. Ingestion doesn't rely on cross-partition order (newer wins, recomputed rollups), so this is safe. Partitions can't be removed again.
- **More read capacity:** run more `read-api` instances behind a load balancer (same host-port caveat). Point them at a MySQL read replica when the primary gets busy.

## Tests

Unit tests run in a Maven container:

```bash
docker run --rm -v "$PWD":/src -v electrosave-m2:/root/.m2 -w /src maven:3.9-eclipse-temurin-21 mvn -B test
```

`scripts/smoke-test.sh` checks behaviour against the running stack, not just liveness:

- Rollups equal their raw readings, and `device_state` matches the newest reading.
- Duplicates and dead letters are counted.
- Cache HIT and MISS behave as described, with 400 and 404 responses where expected.
- The read-only user can't write.
- Partitions exist and consumer lag is reported.

## Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| `read-api` stays in "created" | It waits for `ingest-worker` to be healthy (migrations) | Check `docker compose logs ingest-worker`. Usually MySQL is still initialising on first start. |
| Port already allocated | Another local MySQL, Redis, or Kafka | Stop it, or change the host port in `docker-compose.yml` |
| Lag keeps growing | The worker is retrying a failing batch | Look for repeated errors in the ingest worker log. MySQL down or out of disk is the usual cause. |
| `latest` returns `X-Cache: MISS` every time | Redis unreachable from the ingest worker | Check `electrosave.ingest.cache.failures` and the Redis container |
| Many duplicates right after a deploy | A new consumer group replayed the topic, or a crash replayed a batch | Expected and harmless. Rows are skipped by the primary key. |
| `UNKNOWN_TOPIC_OR_PARTITION` warnings from the ingest worker at startup | `mqtt-bridge` creates the readings topic (broker auto-create is off), and the worker can start first | Harmless if they stop once the bridge is up. Otherwise check the bridge log. |
| Bridge logs `kafka_failures` and forwarding stalls | Long Kafka outage. Un-acked MQTT messages wait for a reconnect. | `docker compose restart mqtt-bridge`. Messages are still queued in Mosquitto. |
| `ts_in_future` dead letters | Device clock more than 5 min ahead | Fix NTP on the device, or raise `electrosave.ingest.max-future-skew` |
| `ts_too_old` dead letters | Device uploaded data older than 7 days | Raise `INGEST_MAX_LATENESS` (keep it below retention), then republish |

## Before production

- **MQTT:** per-device credentials or mTLS, and an ACL so each device can only publish to its own topic. Turn off `allow_anonymous`. Use TLS on 8883.
- **Kafka:** 3 brokers, replication factor 3, `min.insync.replicas=2`.
- **MySQL:** a replica for `read-api`, backups, and secrets from a vault instead of `.env`.
- **Redis:** managed Redis or Sentinel. It's still only a cache.
- **Observability:** add `micrometer-registry-prometheus` and dashboards. Alert on lag first.
- **API:** authentication and rate limiting at a gateway.
