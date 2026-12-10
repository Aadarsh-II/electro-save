# API reference

`read-api` serves device state and usage to dashboards. It's read-only: it connects to MySQL as a SELECT-only user and can't change data.

- **Base URL (local):** `http://localhost:8080`
- **Format:** JSON. Timestamps are ISO-8601 UTC instants, dates are `YYYY-MM-DD` UTC days.
- **Device ids** must match `^[A-Za-z0-9._-]{1,64}$`. Anything else returns `400`.
- **Authentication:** none yet. Put the API behind a gateway before exposing it.

| Method and path | Cached | Description |
|---|---|---|
| [`GET /api/devices`](#list-devices) | No | Devices with their latest state, keyset-paginated |
| [`GET /api/devices/{id}/latest`](#latest-state) | Yes, written through by ingest | Latest reading of one device |
| [`GET /api/devices/{id}/usage/hourly`](#hourly-usage) | Yes, cache-aside per day | Hourly buckets for one UTC day |
| [`GET /api/devices/{id}/usage/daily`](#daily-usage) | Yes, through the per-day hourly entries | Daily totals over a range |

## Caching header

Cached endpoints return `X-Cache: HIT` when the response came from Redis and `X-Cache: MISS` when it was loaded from MySQL. A `MISS` response is written to Redis for the next caller. If Redis is unavailable, requests still succeed, as a `MISS`.

## List devices

```http
GET /api/devices?limit=50&after=meter-0002
```

| Parameter | Default | Notes |
|---|---|---|
| `limit` | `50` | 1 to 500 |
| `after` | empty | Exclusive. Pass the last `deviceId` of the previous page. |

Results are ordered by `deviceId`. A page shorter than `limit` is the last one. This is keyset pagination, so pages stay fast and stable while devices are added, unlike `OFFSET`.

```bash
curl -s 'localhost:8080/api/devices?limit=2&after=meter-0002'
```

```json
[
  {"deviceId": "meter-0003", "lastSeen": "2026-12-10T04:07:22.861Z", "powerW": 981.481, "energyWh": 0.545},
  {"deviceId": "meter-0004", "lastSeen": "2026-12-10T04:07:22.861Z", "powerW": 1682.354, "energyWh": 0.935}
]
```

## Latest state

```http
GET /api/devices/{id}/latest
```

The newest reading the system has stored for the device. The ingest worker writes this key to Redis after every batch, so it's normally a `HIT`.

```bash
curl -si localhost:8080/api/devices/meter-0007/latest
```

```http
HTTP/1.1 200
X-Cache: HIT
Content-Type: application/json

{"deviceId":"meter-0007","lastSeen":"2026-12-10T03:58:04.858Z","powerW":1185.965,"energyWh":0.659}
```

| Field | Meaning |
|---|---|
| `lastSeen` | Timestamp of the newest reading |
| `powerW` | Instantaneous power at that reading, in watts |
| `energyWh` | Energy since the device's previous reading, in watt-hours |

Returns `404` with an empty body if the device has never reported. Not-found results aren't cached.

## Hourly usage

```http
GET /api/devices/{id}/usage/hourly?date=2026-12-10
```

| Parameter | Default | Notes |
|---|---|---|
| `date` | today (UTC) | A UTC day, `YYYY-MM-DD` |

Returns one entry per hour that has readings, oldest first. Hours without readings are left out, not zero-filled. An unknown device or an empty day returns `200` with `[]`.

```bash
curl -s 'localhost:8080/api/devices/meter-0007/usage/hourly?date=2026-12-10'
```

```json
[
  {"hourStart": "2026-12-10T03:00:00Z", "energyWh": 267.252, "avgPowerW": 1036.757, "maxPowerW": 3046.834, "samples": 464}
]
```

| Field | Meaning |
|---|---|
| `hourStart` | Start of the UTC hour |
| `energyWh` | Energy used in the hour (sum of reading deltas) |
| `avgPowerW` | Mean of the readings' power |
| `maxPowerW` | Peak reading in the hour |
| `samples` | Number of readings in the hour |

Caching: key `es:device:{id}:usage:{date}`. TTL is 5 min for today and 6 h for earlier days, with ±10% jitter. The ingest worker deletes the key whenever that day receives data, including late readings, so a `HIT` isn't stale in practice.

## Daily usage

```http
GET /api/devices/{id}/usage/daily?from=2026-12-04&to=2026-12-10
```

| Parameter | Default | Notes |
|---|---|---|
| `to` | today (UTC) | Inclusive |
| `from` | `to` minus 6 days | Inclusive. The range must be ascending and at most 31 days. |

Returns one entry per day in the range, including days without data (zeros).

```bash
curl -s 'localhost:8080/api/devices/meter-0007/usage/daily?from=2026-12-09&to=2026-12-10'
```

```json
[
  {"date": "2026-12-09", "energyWh": 0.0, "peakPowerW": 0.0, "samples": 0},
  {"date": "2026-12-10", "energyWh": 268.657, "peakPowerW": 3046.834, "samples": 467}
]
```

| Field | Meaning |
|---|---|
| `date` | UTC day |
| `energyWh` | Sum of that day's hourly energy |
| `peakPowerW` | Highest hourly `maxPowerW` that day |
| `samples` | Number of readings that day |

Each day is built from that day's cached hourly entry, so this endpoint has no keys of its own and no `X-Cache` header.

## Errors

Validation errors return `400` with a JSON body:

```json
{"error": "invalid device id"}
```

| Status | `error` | When |
|---|---|---|
| 400 | `invalid device id` | The id in the path doesn't match the allowed pattern |
| 400 | `limit must be between 1 and 500` | `limit` out of range |
| 400 | `from..to must be ascending and at most 31 days` | Bad daily range |
| 400 | `invalid value for date` (or `from`, `to`, `limit`) | Parameter can't be parsed |
| 404 | *(empty body)* | `/latest` for a device that has never reported |
| 500 | Spring Boot default error body | MySQL unavailable (Redis failures don't cause errors) |

## Operational endpoints

Both `read-api` (port 8080) and `ingest-worker` (port 8081) expose Spring Boot Actuator:

| Path | Notes |
|---|---|
| `/actuator/health` | Used by the Docker Compose health checks |
| `/actuator/metrics` and `/actuator/metrics/{name}` | Ingest counters are listed in [operations.md](operations.md#metrics) |
| `/actuator/info` | |
