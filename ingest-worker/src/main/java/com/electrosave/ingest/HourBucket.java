package com.electrosave.ingest;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;

/** One device-hour of usage; the unit the rollup table is keyed and recomputed by. */
public record HourBucket(String deviceId, Instant hourStart) {

    public static HourBucket of(String deviceId, Instant ts) {
        return new HourBucket(deviceId, ts.truncatedTo(ChronoUnit.HOURS));
    }

    public Instant hourEnd() {
        return hourStart.plus(1, ChronoUnit.HOURS);
    }

    public LocalDate day() {
        return LocalDate.ofInstant(hourStart, ZoneOffset.UTC);
    }
}
