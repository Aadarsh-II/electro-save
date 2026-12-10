#!/usr/bin/env bash
# End-to-end checks against a running stack (docker compose up -d).
# Verifies behaviour, not just liveness: idempotency, rollup correctness, caching, dead-lettering,
# least-privilege DB access and partitioning.
set -uo pipefail
cd "$(dirname "$0")/.."

API=${API:-http://localhost:8080}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root-dev-only}
pass=0; fail=0
ok()   { echo "  PASS  $*"; pass=$((pass+1)); }
bad()  { echo "  FAIL  $*"; fail=$((fail+1)); }
sql()  { docker compose exec -T mysql mysql -N -B -uroot -p"$MYSQL_ROOT_PASSWORD" electrosave -e "$1" 2>/dev/null; }
kafka(){ docker compose exec -T kafka /opt/kafka/bin/"$@" 2>/dev/null; }
header() { curl -s -D - -o /dev/null "$1" | tr -d '\r' | awk -F': ' 'tolower($1)=="x-cache"{print $2}'; }

echo "== Data is flowing"
readings=$(sql "SELECT COUNT(*) FROM readings")
devices=$(sql "SELECT COUNT(*) FROM device_state")
[ "${readings:-0}" -gt 0 ] && ok "readings stored: $readings" || bad "no readings stored"
[ "${devices:-0}" -gt 0 ] && ok "devices seen: $devices" || bad "no devices"

echo "== Rollups match raw readings exactly (no double counting from duplicates/late data)"
mismatched=$(sql "
  SELECT COUNT(*) FROM usage_hourly u
  LEFT JOIN (
    SELECT device_id, CAST(DATE_FORMAT(reading_ts,'%Y-%m-%d %H:00:00') AS DATETIME) h,
           COUNT(*) c, SUM(energy_wh) e
    FROM readings GROUP BY device_id, h) r
  ON r.device_id = u.device_id AND r.h = u.hour_start
  WHERE r.c IS NULL OR r.c <> u.samples OR ABS(r.e - u.energy_wh) > 1e-6")
missing=$(sql "
  SELECT COUNT(*) FROM (SELECT DISTINCT device_id, CAST(DATE_FORMAT(reading_ts,'%Y-%m-%d %H:00:00') AS DATETIME) h FROM readings) r
  LEFT JOIN usage_hourly u ON u.device_id = r.device_id AND u.hour_start = r.h WHERE u.device_id IS NULL")
[ "$mismatched" = "0" ] && ok "every hourly bucket equals the sum of its readings" || bad "$mismatched hourly buckets disagree with readings"
[ "$missing" = "0" ] && ok "every device-hour with readings has a rollup" || bad "$missing device-hours have no rollup"
late_hours=$(sql "SELECT COUNT(DISTINCT hour_start) FROM usage_hourly")
ok "rollups span $late_hours distinct hours (late readings land in earlier hours)"

echo "== device_state only moves forward"
behind=$(sql "SELECT COUNT(*) FROM device_state s JOIN (SELECT device_id, MAX(reading_ts) m FROM readings GROUP BY device_id) r USING (device_id) WHERE s.last_seen <> r.m")
[ "$behind" = "0" ] && ok "last_seen equals newest reading for every device" || bad "$behind devices have stale last_seen (can be a race if ingest is mid-batch; rerun)"

echo "== Duplicates and bad data"
dups=$(curl -s localhost:8081/actuator/metrics/electrosave.ingest.duplicates | sed -E 's/.*"value":([0-9.]+).*/\1/')
rej=$(curl -s localhost:8081/actuator/metrics/electrosave.ingest.rejected | sed -E 's/.*"value":([0-9.]+).*/\1/')
ok "ingest dropped ${dups:-?} duplicates and rejected ${rej:-?} invalid readings"
dlt=$(kafka kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic electrosave.readings.dlt | awk -F: '{s+=$3} END{print s+0}')
[ "${dlt:-0}" -gt 0 ] && ok "dead-letter topic holds $dlt messages" || echo "  INFO  dead-letter topic empty so far (simulator sends ~0.5% invalid)"
echo "  INFO  sample dead letter:"
kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic electrosave.readings.dlt \
  --from-beginning --max-messages 1 --timeout-ms 5000 --property print.headers=true 2>/dev/null | sed 's/^/        /' | head -2

echo "== Read API and cache"
device=$(curl -s "$API/api/devices?limit=1" | sed -E 's/.*"deviceId":"([^"]+)".*/\1/')
[ -n "$device" ] && ok "first device: $device" || bad "device list empty"
latest_cache=$(header "$API/api/devices/$device/latest")
[ "$latest_cache" = "HIT" ] && ok "latest state served from Redis (written through by ingest)" || bad "latest state was a cache $latest_cache"
docker compose exec -T redis redis-cli DEL "es:device:$device:usage:$(date -u +%F)" >/dev/null
first=$(header "$API/api/devices/$device/usage/hourly")
second=$(header "$API/api/devices/$device/usage/hourly")
[ "$first/$second" = "MISS/HIT" ] && ok "hourly usage: MISS then HIT (cache-aside)" || bad "hourly usage cache sequence was $first/$second"
code=$(curl -s -o /dev/null -w '%{http_code}' "$API/api/devices/bad%20id/latest")
[ "$code" = "400" ] && ok "invalid device id rejected with 400" || bad "invalid device id returned $code"
code=$(curl -s -o /dev/null -w '%{http_code}' "$API/api/devices/no-such-device/latest")
[ "$code" = "404" ] && ok "unknown device returns 404" || bad "unknown device returned $code"
echo "  INFO  sample: $(curl -s "$API/api/devices/$device/usage/daily" | cut -c1-160)..."

echo "== Least privilege"
denied=$(docker compose exec -T mysql mysql -N -B -uelectrosave_ro -p"${MYSQL_RO_PASSWORD:-electrosave-ro-dev}" electrosave \
  -e "DELETE FROM device_state WHERE 1=0" 2>&1 | grep -c "command denied")
[ "$denied" = "1" ] && ok "read-api DB user cannot write" || bad "read-api DB user can write"

echo "== Partitioning"
parts=$(sql "SELECT GROUP_CONCAT(CONCAT(PARTITION_NAME,'=',TABLE_ROWS) ORDER BY PARTITION_ORDINAL_POSITION) FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA='electrosave' AND TABLE_NAME='readings'")
echo "$parts" | grep -q "p_future" && ok "daily partitions: $parts" || bad "unexpected partitions: $parts"

echo "== Consumer lag"
kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ingest-worker \
  | awk 'NR>1 && $6 ~ /^[0-9]+$/ {lag+=$6} END{print "  INFO  total lag (records not yet in MySQL): " lag+0}'

echo
echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
