package com.electrosave.common;

import java.time.Instant;

/**
 * One smart-meter sample as it travels MQTT -> Kafka -> MySQL.
 *
 * <p>{@code energyWh} is the energy consumed since the device's previous reading (a delta,
 * not a cumulative meter value), so hourly usage is simply the sum of deltas. Numeric
 * fields are boxed so a missing field deserializes to {@code null} and is rejected,
 * instead of silently becoming 0.
 */
public record Reading(String deviceId, Instant ts, Double powerW, Double energyWh) {

    public Reading withDeviceId(String newDeviceId) {
        return new Reading(newDeviceId, ts, powerW, energyWh);
    }

    public Reading withTs(Instant newTs) {
        return new Reading(deviceId, newTs, powerW, energyWh);
    }
}
