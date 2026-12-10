package com.electrosave.common;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class TopicsTest {

    @Test
    void roundTripsDeviceIdThroughMqttTopic() {
        String topic = Topics.mqttTopicFor("meter-0001");
        assertThat(topic).isEqualTo("electrosave/devices/meter-0001/readings");
        assertThat(Topics.deviceIdFromMqttTopic(topic)).contains("meter-0001");
    }

    @Test
    void rejectsTopicsWithWrongShapeOrUnsafeIds() {
        assertThat(Topics.deviceIdFromMqttTopic("electrosave/devices/a/b/readings")).isEmpty();
        assertThat(Topics.deviceIdFromMqttTopic("electrosave/devices//readings")).isEmpty();
        assertThat(Topics.deviceIdFromMqttTopic("other/devices/x/readings")).isEmpty();
        assertThat(Topics.deviceIdFromMqttTopic(null)).isEmpty();
    }

    @Test
    void deviceIdRules() {
        assertThat(DeviceIds.isValid("meter_01.a-b")).isTrue();
        assertThat(DeviceIds.isValid("x".repeat(65))).isFalse();
        assertThat(DeviceIds.isValid("has space")).isFalse();
        assertThat(DeviceIds.isValid("")).isFalse();
    }
}
