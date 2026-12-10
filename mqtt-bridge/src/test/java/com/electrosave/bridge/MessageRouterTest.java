package com.electrosave.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class MessageRouterTest {

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    private final MessageRouter router = new MessageRouter(mapper);

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void forwardsValidReadingKeyedByTopicDevice() {
        var route = router.route("electrosave/devices/meter-1/readings",
                bytes("{\"ts\":\"2026-12-10T10:00:00Z\",\"powerW\":120.5,\"energyWh\":0.07}"));

        assertThat(route).isInstanceOf(MessageRouter.Forward.class);
        var forward = (MessageRouter.Forward) route;
        assertThat(forward.deviceId()).isEqualTo("meter-1");
        assertThat(forward.json()).contains("\"deviceId\":\"meter-1\"").contains("2026-12-10T10:00:00Z");
    }

    @Test
    void deadLettersGarbageAndSpoofedDeviceIds() {
        var garbage = router.route("electrosave/devices/meter-1/readings", bytes("{not json"));
        assertThat(garbage).isInstanceOfSatisfying(MessageRouter.DeadLetter.class,
                d -> assertThat(d.error()).isEqualTo("unparseable_json"));

        var spoofed = router.route("electrosave/devices/meter-1/readings",
                bytes("{\"deviceId\":\"meter-2\",\"ts\":\"2026-12-10T10:00:00Z\",\"powerW\":1,\"energyWh\":1}"));
        assertThat(spoofed).isInstanceOfSatisfying(MessageRouter.DeadLetter.class,
                d -> assertThat(d.error()).isEqualTo("device_id_mismatch"));

        var badTopic = router.route("somewhere/else", bytes("{}"));
        assertThat(badTopic).isInstanceOfSatisfying(MessageRouter.DeadLetter.class,
                d -> assertThat(d.error()).startsWith("invalid_topic"));
    }
}
