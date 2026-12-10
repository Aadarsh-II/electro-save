package com.electrosave.api;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * TTLs are a safety net: the ingest worker evicts or overwrites keys when data changes,
 * so TTLs only bound staleness if that write is ever missed.
 *
 * @param todayTtl   hourly usage for the current UTC day (still changing)
 * @param pastTtl    hourly usage for earlier days (changes only with late data)
 * @param latestTtl  latest device state filled on a cache miss
 * @param jitter     +/- fraction applied to every TTL so keys written together don't expire together
 */
@ConfigurationProperties("electrosave.cache")
public record CacheProperties(
        @DefaultValue("5m") Duration todayTtl,
        @DefaultValue("6h") Duration pastTtl,
        @DefaultValue("1h") Duration latestTtl,
        @DefaultValue("0.1") double jitter) {
}
