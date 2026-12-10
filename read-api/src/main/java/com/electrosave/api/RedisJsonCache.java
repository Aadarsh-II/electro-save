package com.electrosave.api;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Optional;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Cache-aside over Redis with JSON values. If Redis is unavailable, reads fall through to the
 * loader (MySQL) instead of failing the request: the cache is an optimisation, not a dependency.
 */
@Component
public class RedisJsonCache {

    private static final Logger log = LoggerFactory.getLogger(RedisJsonCache.class);

    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final SingleFlight singleFlight;

    public RedisJsonCache(StringRedisTemplate redis, ObjectMapper mapper, SingleFlight singleFlight) {
        this.redis = redis;
        this.mapper = mapper;
        this.singleFlight = singleFlight;
    }

    /**
     * @param loader returns empty when the underlying data doesn't exist; empty results are not cached
     */
    public <T> Optional<Cached<T>> get(String key, TypeReference<T> type, Duration ttl, Supplier<Optional<T>> loader) {
        Optional<T> hit = read(key, type);
        if (hit.isPresent()) {
            return Optional.of(new Cached<>(hit.get(), true));
        }
        Optional<T> loaded = singleFlight.load(key, () -> {
            Optional<T> value = loader.get();
            value.ifPresent(v -> write(key, v, ttl));
            return value;
        });
        return loaded.map(v -> new Cached<>(v, false));
    }

    private <T> Optional<T> read(String key, TypeReference<T> type) {
        try {
            String json = redis.opsForValue().get(key);
            return json == null ? Optional.empty() : Optional.of(mapper.readValue(json, type));
        } catch (Exception e) {
            log.warn("Redis read failed for {}, falling back to MySQL: {}", key, e.getMessage());
            return Optional.empty();
        }
    }

    private void write(String key, Object value, Duration ttl) {
        try {
            redis.opsForValue().set(key, mapper.writeValueAsString(value), ttl);
        } catch (Exception e) {
            log.warn("Redis write failed for {}: {}", key, e.getMessage());
        }
    }
}
