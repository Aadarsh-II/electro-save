package com.electrosave.bridge;

import com.electrosave.common.Topics;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Forwards device readings from MQTT to Kafka with at-least-once delivery.
 *
 * <p>Manual MQTT acks: the PUBACK goes back to the broker only after Kafka has
 * acknowledged the write (acks=all). If the bridge dies in between, the broker redelivers
 * (persistent session), and the duplicate is removed downstream by the ingest worker's
 * idempotent insert. Duplicates are cheap; lost readings are not.
 */
@Component
@EnableScheduling
class MqttToKafkaBridge implements SmartLifecycle, MqttCallbackExtended {

    private static final Logger log = LoggerFactory.getLogger(MqttToKafkaBridge.class);

    private final BridgeProperties props;
    private final MessageRouter router;
    private final KafkaTemplate<String, String> kafka;

    private final AtomicLong forwarded = new AtomicLong();
    private final AtomicLong deadLettered = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();

    private volatile MqttClient client;
    private volatile boolean running;

    MqttToKafkaBridge(BridgeProperties props, MessageRouter router, KafkaTemplate<String, String> kafka) {
        this.props = props;
        this.router = router;
        this.kafka = kafka;
    }

    @Override
    public void start() {
        try {
            client = new MqttClient(props.url(), props.clientId(), new MemoryPersistence());
            client.setManualAcks(true);
            client.setCallback(this);
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(false);
            options.setAutomaticReconnect(true);
            options.setMaxInflight(props.maxInflight());
            options.setKeepAliveInterval(30);
            connectWithRetry(options);
            running = true;
        } catch (MqttException e) {
            throw new IllegalStateException("Cannot create MQTT client for " + props.url(), e);
        }
    }

    /** Paho's automatic reconnect only kicks in after a first successful connect. */
    private void connectWithRetry(MqttConnectOptions options) throws MqttException {
        for (int attempt = 1; ; attempt++) {
            try {
                client.connect(options);
                return;
            } catch (MqttException e) {
                if (attempt >= 30) {
                    throw e;
                }
                log.warn("MQTT connect to {} failed (attempt {}): {}", props.url(), attempt, e.getMessage());
                sleep(2000);
            }
        }
    }

    @Override
    public void connectComplete(boolean reconnect, String serverUri) {
        try {
            client.subscribe(props.topicFilter(), props.qos());
            log.info("{} to {}, subscribed to {}", reconnect ? "Reconnected" : "Connected", serverUri, props.topicFilter());
        } catch (MqttException e) {
            log.error("Subscribe to {} failed", props.topicFilter(), e);
        }
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
        int id = message.getId();
        int qos = message.getQos();
        ProducerRecord<String, String> record = switch (router.route(topic, message.getPayload())) {
            case MessageRouter.Forward f -> new ProducerRecord<>(Topics.READINGS, f.deviceId(), f.json());
            case MessageRouter.DeadLetter d -> deadLetterRecord(topic, d);
        };
        boolean isDeadLetter = Topics.DEAD_LETTER.equals(record.topic());
        kafka.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                // Not acking means the broker keeps the message for redelivery on reconnect.
                failed.incrementAndGet();
                log.error("Kafka write failed for MQTT message {} on {}; leaving it un-acked", id, topic, ex);
                return;
            }
            (isDeadLetter ? deadLettered : forwarded).incrementAndGet();
            ack(id, qos);
        });
    }

    private ProducerRecord<String, String> deadLetterRecord(String topic, MessageRouter.DeadLetter d) {
        var record = new ProducerRecord<String, String>(Topics.DEAD_LETTER, d.deviceId(), d.rawPayload());
        record.headers().add("x-error", d.error().getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-source", "mqtt-bridge".getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-mqtt-topic", topic.getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private void ack(int id, int qos) {
        if (qos == 0) {
            return;
        }
        try {
            client.messageArrivedComplete(id, qos);
        } catch (MqttException e) {
            log.warn("Could not ack MQTT message {}; broker will redeliver", id, e);
        }
    }

    @Override
    public void connectionLost(Throwable cause) {
        log.warn("MQTT connection lost: {}; reconnecting", cause.getMessage());
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        // Only relevant for publishing; the bridge only subscribes.
    }

    @Scheduled(fixedDelayString = "${electrosave.stats-interval:30s}", initialDelayString = "${electrosave.stats-interval:30s}")
    void logStats() {
        log.info("bridge stats: forwarded={} dead_lettered={} kafka_failures={}", forwarded.get(), deadLettered.get(), failed.get());
    }

    @Override
    public void stop() {
        running = false;
        if (client == null) {
            return;
        }
        try {
            if (client.isConnected()) {
                client.disconnect(5000);
            }
            client.close();
        } catch (MqttException e) {
            log.warn("Error while closing MQTT client", e);
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Start after the Kafka producer infrastructure, stop before it. */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
