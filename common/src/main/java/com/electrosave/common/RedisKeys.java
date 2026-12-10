package com.electrosave.common;

import java.time.LocalDate;

/**
 * Redis key layout. The ingest worker writes {@link #latest} and deletes {@link #usageDay};
 * the read API reads both, so the format must live in one place.
 */
public final class RedisKeys {

    private static final String PREFIX = "es:device:";

    private RedisKeys() {
    }

    /** JSON {@link DeviceLatest}; written through by the ingest worker after every batch. */
    public static String latest(String deviceId) {
        return PREFIX + deviceId + ":latest";
    }

    /** JSON list of hourly buckets for one UTC day; cache-aside in the API, evicted by the ingest worker. */
    public static String usageDay(String deviceId, LocalDate day) {
        return PREFIX + deviceId + ":usage:" + day;
    }
}
