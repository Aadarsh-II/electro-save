package com.electrosave.bridge;

import com.electrosave.common.Reading;
import com.electrosave.common.Topics;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.springframework.stereotype.Component;

/**
 * Decides where an MQTT message goes. Pure logic (no I/O) so it is unit-testable.
 *
 * <p>The device id comes from the MQTT topic, which is what broker ACLs authenticate in
 * production; a payload claiming a different device is treated as bad data.
 * Only the payload's shape is checked here. Value rules (ranges, timestamps) live in the
 * ingest worker, because Kafka is a trust boundary of its own.
 */
@Component
class MessageRouter {

    sealed interface Route permits Forward, DeadLetter {
    }

    record Forward(String deviceId, String json) implements Route {
    }

    record DeadLetter(String deviceId, String rawPayload, String error) implements Route {
    }

    private final ObjectMapper mapper;

    MessageRouter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    Route route(String mqttTopic, byte[] payload) {
        String raw = new String(payload, StandardCharsets.UTF_8);
        Optional<String> topicDevice = Topics.deviceIdFromMqttTopic(mqttTopic);
        if (topicDevice.isEmpty()) {
            return new DeadLetter(null, raw, "invalid_topic:" + mqttTopic);
        }
        String deviceId = topicDevice.get();
        Reading reading;
        try {
            reading = mapper.readValue(payload, Reading.class);
        } catch (Exception e) {
            return new DeadLetter(deviceId, raw, "unparseable_json");
        }
        if (reading == null) {
            return new DeadLetter(deviceId, raw, "empty_payload");
        }
        if (reading.deviceId() != null && !reading.deviceId().equals(deviceId)) {
            return new DeadLetter(deviceId, raw, "device_id_mismatch");
        }
        try {
            return new Forward(deviceId, mapper.writeValueAsString(reading.withDeviceId(deviceId)));
        } catch (JsonProcessingException e) {
            return new DeadLetter(deviceId, raw, "reserialize_failed");
        }
    }
}
