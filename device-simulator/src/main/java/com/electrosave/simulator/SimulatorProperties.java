package com.electrosave.simulator;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param duplicateRate chance a reading is published twice (what a device retry looks like)
 * @param lateRate      chance of an extra reading stamped 5-90 minutes in the past (buffered offline data)
 * @param invalidRate   chance of a malformed or out-of-range message (should land in the dead-letter topic)
 */
@ConfigurationProperties("electrosave.sim")
public record SimulatorProperties(
        @DefaultValue("tcp://localhost:1883") String mqttUrl,
        @DefaultValue("50") int devices,
        @DefaultValue("meter-") String devicePrefix,
        @DefaultValue("2s") Duration interval,
        @DefaultValue("0.03") double duplicateRate,
        @DefaultValue("0.02") double lateRate,
        @DefaultValue("0.005") double invalidRate) {
}
