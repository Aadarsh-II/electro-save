package com.electrosave.simulator;

import com.electrosave.common.Reading;
import com.electrosave.common.Topics;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/** Simulates a fleet of smart meters, each a random walk around its own baseline load. */
@Component
class DeviceSimulator implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(DeviceSimulator.class);

    private final SimulatorProperties props;
    private final ObjectMapper mapper;
    private final Random random = new Random();
    private final List<double[]> powerByDevice = new ArrayList<>();

    private final AtomicLong published = new AtomicLong();
    private final AtomicLong duplicates = new AtomicLong();
    private final AtomicLong late = new AtomicLong();
    private final AtomicLong invalid = new AtomicLong();

    private ScheduledExecutorService scheduler;
    private MqttClient client;
    private volatile boolean running;

    DeviceSimulator(SimulatorProperties props, ObjectMapper mapper) {
        this.props = props;
        this.mapper = mapper;
    }

    @Override
    public void start() {
        for (int i = 0; i < props.devices(); i++) {
            double baseline = 80 + random.nextDouble() * 1500; // watts
            powerByDevice.add(new double[] {baseline, baseline});
        }
        try {
            client = new MqttClient(props.mqttUrl(), "electrosave-sim-" + UUID.randomUUID(), new MemoryPersistence());
            MqttConnectOptions options = new MqttConnectOptions();
            options.setAutomaticReconnect(true);
            options.setCleanSession(true);
            options.setMaxInflight(Math.max(100, props.devices() * 4));
            connectWithRetry(options);
        } catch (MqttException e) {
            throw new IllegalStateException("Cannot connect simulator to " + props.mqttUrl(), e);
        }
        scheduler = Executors.newSingleThreadScheduledExecutor();
        long periodMs = props.interval().toMillis();
        scheduler.scheduleAtFixedRate(this::tick, 0, periodMs, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::logStats, 10, 10, TimeUnit.SECONDS);
        running = true;
        log.info("Simulating {} devices every {} against {}", props.devices(), props.interval(), props.mqttUrl());
    }

    private void connectWithRetry(MqttConnectOptions options) throws MqttException {
        for (int attempt = 1; ; attempt++) {
            try {
                client.connect(options);
                return;
            } catch (MqttException e) {
                if (attempt >= 30) {
                    throw e;
                }
                log.warn("MQTT connect failed (attempt {}): {}", attempt, e.getMessage());
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    private void tick() {
        if (!client.isConnected()) {
            return; // automatic reconnect in progress; a real meter would buffer, we just skip
        }
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        double hours = props.interval().toMillis() / 3_600_000.0;
        for (int i = 0; i < props.devices(); i++) {
            String deviceId = props.devicePrefix() + String.format("%04d", i + 1);
            String topic = Topics.mqttTopicFor(deviceId);
            double power = nextPower(i);
            try {
                byte[] payload = json(new Reading(deviceId, now, round(power), round(power * hours)));
                publish(topic, payload);
                if (random.nextDouble() < props.duplicateRate()) {
                    publish(topic, payload);
                    duplicates.incrementAndGet();
                }
                if (random.nextDouble() < props.lateRate()) {
                    Instant past = now.minus(5 + random.nextInt(86), ChronoUnit.MINUTES).plusMillis(random.nextInt(1000));
                    publish(topic, json(new Reading(deviceId, past, round(power), round(power * hours))));
                    late.incrementAndGet();
                }
                if (random.nextDouble() < props.invalidRate()) {
                    publish(topic, invalidPayload(deviceId, now));
                    invalid.incrementAndGet();
                }
            } catch (Exception e) {
                log.warn("Publish failed for {}: {}", deviceId, e.getMessage());
            }
        }
    }

    private double nextPower(int device) {
        double[] state = powerByDevice.get(device); // [baseline, current]
        double next = state[1] + random.nextGaussian() * state[0] * 0.05 + (state[0] - state[1]) * 0.1;
        if (random.nextDouble() < 0.01) {
            next += state[0] * 2; // appliance switching on
        }
        state[1] = Math.max(0, next);
        return state[1];
    }

    private byte[] invalidPayload(String deviceId, Instant now) throws JsonProcessingException {
        return switch (random.nextInt(3)) {
            case 0 -> "{\"deviceId\":\"%s\",\"ts\":".formatted(deviceId).getBytes(StandardCharsets.UTF_8);
            case 1 -> json(new Reading(deviceId, now, -42.0, 0.1));
            default -> json(new Reading(deviceId, now.plus(2, ChronoUnit.HOURS), 10.0, 0.1));
        };
    }

    private void publish(String topic, byte[] payload) throws MqttException {
        client.publish(topic, payload, 1, false);
        published.incrementAndGet();
    }

    private byte[] json(Reading reading) throws JsonProcessingException {
        return mapper.writeValueAsBytes(reading);
    }

    private static double round(double v) {
        return Math.round(v * 1000) / 1000.0;
    }

    private void logStats() {
        log.info("sim stats: published={} (duplicates={} late={} invalid={})",
                published.get(), duplicates.get(), late.get(), invalid.get());
    }

    @Override
    public void stop() {
        running = false;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        try {
            if (client != null && client.isConnected()) {
                client.disconnect(2000);
            }
        } catch (MqttException e) {
            log.warn("Error disconnecting", e);
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
