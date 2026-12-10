package com.electrosave.common;

import java.time.Instant;

/** Current state of a device; written through to Redis by the ingest worker, read by the API. */
public record DeviceLatest(String deviceId, Instant lastSeen, double powerW, double energyWh) {
}
