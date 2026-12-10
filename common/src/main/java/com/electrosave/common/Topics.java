package com.electrosave.common;

import java.util.Optional;

/** MQTT and Kafka topic names shared by every service. */
public final class Topics {

    /** Kafka topic holding validated-shape readings, keyed by device id so each device stays ordered. */
    public static final String READINGS = "electrosave.readings";

    /** Kafka topic for messages that could not be processed; the original payload plus an x-error header. */
    public static final String DEAD_LETTER = "electrosave.readings.dlt";

    private static final String MQTT_PREFIX = "electrosave/devices/";
    private static final String MQTT_SUFFIX = "/readings";

    /** Wildcard subscription used by the bridge. */
    public static final String MQTT_READINGS_FILTER = MQTT_PREFIX + "+" + MQTT_SUFFIX;

    private Topics() {
    }

    public static String mqttTopicFor(String deviceId) {
        return MQTT_PREFIX + deviceId + MQTT_SUFFIX;
    }

    /** Extracts the device id from {@code electrosave/devices/<id>/readings}, if the topic has that shape. */
    public static Optional<String> deviceIdFromMqttTopic(String topic) {
        if (topic == null || !topic.startsWith(MQTT_PREFIX) || !topic.endsWith(MQTT_SUFFIX)) {
            return Optional.empty();
        }
        String id = topic.substring(MQTT_PREFIX.length(), topic.length() - MQTT_SUFFIX.length());
        return DeviceIds.isValid(id) ? Optional.of(id) : Optional.empty();
    }
}
