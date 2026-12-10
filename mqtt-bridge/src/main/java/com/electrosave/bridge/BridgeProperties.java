package com.electrosave.bridge;

import com.electrosave.common.Topics;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param clientId     fixed id + clean-session=false makes the broker queue QoS 1 messages while the bridge is down
 * @param maxInflight  upper bound on un-acked MQTT messages waiting for Kafka
 */
@ConfigurationProperties("electrosave.mqtt")
public record BridgeProperties(
        @DefaultValue("tcp://localhost:1883") String url,
        @DefaultValue("electrosave-bridge") String clientId,
        @DefaultValue(Topics.MQTT_READINGS_FILTER) String topicFilter,
        @DefaultValue("1") int qos,
        @DefaultValue("1000") int maxInflight,
        @DefaultValue("6") int readingsPartitions) {
}
