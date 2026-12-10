package com.electrosave.ingest;

import com.electrosave.common.DeviceLatest;
import com.electrosave.common.RedisKeys;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.StringRedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Runs after the batch transaction commits. MySQL stays the source of truth; Redis is updated from it.
 *
 * <ul>
 *   <li>Write-through: re-read the committed {@code device_state} rows and SET them, so "current usage"
 *       reads never reach MySQL. Reading back from the database (rather than trusting the batch) means
 *       a late reading can't push an older state into the cache.</li>
 *   <li>Invalidate: delete the cached hourly series for every day the batch touched.</li>
 * </ul>
 *
 * <p>A Redis outage must not stall ingestion, so failures are logged and counted, not thrown;
 * TTLs bound how stale the cache can get.
 */
@Component
public class CacheRefresher {

    private static final Logger log = LoggerFactory.getLogger(CacheRefresher.class);

    private final NamedParameterJdbcTemplate jdbc;
    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final IngestProperties props;
    private final IngestMetrics metrics;

    public CacheRefresher(NamedParameterJdbcTemplate jdbc, StringRedisTemplate redis, ObjectMapper mapper,
                          IngestProperties props, IngestMetrics metrics) {
        this.jdbc = jdbc;
        this.redis = redis;
        this.mapper = mapper;
        this.props = props;
        this.metrics = metrics;
    }

    public void afterCommit(BatchPlan plan) {
        try {
            List<String> deviceIds = plan.devices().stream().map(BatchPlan.DeviceSummary::deviceId).toList();
            List<DeviceLatest> states = jdbc.query(
                    "SELECT device_id, last_seen, power_w, energy_wh FROM device_state WHERE device_id IN (:ids)",
                    Map.of("ids", deviceIds),
                    (rs, i) -> new DeviceLatest(
                            rs.getString("device_id"),
                            rs.getObject("last_seen", LocalDateTime.class).toInstant(ZoneOffset.UTC),
                            rs.getDouble("power_w"),
                            rs.getDouble("energy_wh")));
            Set<String> staleDayKeys = staleDayKeys(plan.buckets());
            long ttlSeconds = props.latestTtl().toSeconds();
            List<String> payloads = serialize(states);

            redis.executePipelined((RedisCallback<Object>) connection -> {
                StringRedisConnection c = (StringRedisConnection) connection;
                for (int i = 0; i < states.size(); i++) {
                    c.setEx(RedisKeys.latest(states.get(i).deviceId()), ttlSeconds, payloads.get(i));
                }
                if (!staleDayKeys.isEmpty()) {
                    c.del(staleDayKeys.toArray(String[]::new));
                }
                return null;
            });
        } catch (RuntimeException e) {
            metrics.cacheFailure();
            log.warn("Cache refresh failed; serving may be stale until TTL expiry: {}", e.getMessage());
        }
    }

    static Set<String> staleDayKeys(Collection<HourBucket> buckets) {
        Set<String> keys = new LinkedHashSet<>();
        for (HourBucket b : buckets) {
            keys.add(RedisKeys.usageDay(b.deviceId(), b.day()));
        }
        return keys;
    }

    private List<String> serialize(List<DeviceLatest> states) {
        return states.stream().map(s -> {
            try {
                return mapper.writeValueAsString(s);
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(e);
            }
        }).toList();
    }
}
