package com.electrosave.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import com.electrosave.common.Reading;
import com.electrosave.common.Topics;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class BatchPlannerTest {

    private static final Instant NOW = Instant.parse("2026-12-10T10:30:00Z");

    private final BatchPlanner planner = new BatchPlanner(
            new ObjectMapper().registerModule(new JavaTimeModule()),
            Clock.fixed(NOW, ZoneOffset.UTC),
            new IngestProperties(Duration.ofMinutes(5), Duration.ofDays(7), 1000, 200, Duration.ofHours(1)));

    private final List<ConsumerRecord<String, String>> records = new ArrayList<>();

    private void add(String key, String json) {
        records.add(new ConsumerRecord<>(Topics.READINGS, 0, records.size(), key, json));
    }

    private void add(String device, String ts, double power, double energy) {
        add(device, "{\"deviceId\":\"%s\",\"ts\":\"%s\",\"powerW\":%s,\"energyWh\":%s}".formatted(device, ts, power, energy));
    }

    @Test
    void dropsExactRepeatsWithinBatchAndKeepsTheFirst() {
        add("m1", "2026-12-10T10:00:00.123Z", 100, 1);
        add("m1", "2026-12-10T10:00:00.123Z", 999, 9);
        add("m1", "2026-12-10T10:00:00.1239Z", 555, 5); // same millisecond once truncated

        BatchPlan plan = planner.plan(records);

        assertThat(plan.readings()).hasSize(1);
        assertThat(plan.readings().getFirst().powerW()).isEqualTo(100);
        assertThat(plan.inBatchDuplicates()).isEqualTo(2);
    }

    @Test
    void sortsByDeviceThenTimeAndSummarisesEachDevice() {
        add("m2", "2026-12-10T10:05:00Z", 50, 1);
        add("m1", "2026-12-10T10:10:00Z", 300, 3);
        add("m1", "2026-12-10T09:59:00Z", 100, 1); // late reading, previous hour
        add("m1", "2026-12-10T10:01:00Z", 200, 2);

        BatchPlan plan = planner.plan(records);

        assertThat(plan.readings()).extracting(Reading::deviceId, r -> r.ts().toString()).containsExactly(
                org.assertj.core.groups.Tuple.tuple("m1", "2026-12-10T09:59:00Z"),
                org.assertj.core.groups.Tuple.tuple("m1", "2026-12-10T10:01:00Z"),
                org.assertj.core.groups.Tuple.tuple("m1", "2026-12-10T10:10:00Z"),
                org.assertj.core.groups.Tuple.tuple("m2", "2026-12-10T10:05:00Z"));

        BatchPlan.DeviceSummary m1 = plan.devices().stream().filter(d -> d.deviceId().equals("m1")).findFirst().orElseThrow();
        assertThat(m1.latest().powerW()).isEqualTo(300);
        assertThat(m1.earliestTs()).isEqualTo(Instant.parse("2026-12-10T09:59:00Z"));

        assertThat(plan.buckets()).containsExactlyInAnyOrder(
                new HourBucket("m1", Instant.parse("2026-12-10T09:00:00Z")),
                new HourBucket("m1", Instant.parse("2026-12-10T10:00:00Z")),
                new HourBucket("m2", Instant.parse("2026-12-10T10:00:00Z")));
    }

    @Test
    void rejectsBadRecordsWithAReason() {
        add("m1", "{not json");
        add("m1", "{\"deviceId\":\"m2\",\"ts\":\"2026-12-10T10:00:00Z\",\"powerW\":1,\"energyWh\":1}");
        add("m1", "{\"deviceId\":\"m1\",\"powerW\":1,\"energyWh\":1}");
        add("m1", "{\"deviceId\":\"m1\",\"ts\":\"2026-12-10T10:00:00Z\",\"energyWh\":1}");
        add("m1", "2026-12-10T10:00:00Z", -5, 1);
        add("m1", "2026-12-10T11:00:00Z", 1, 1);          // 30 min in the future
        add("m1", "2026-11-01T00:00:00Z", 1, 1);          // older than 7 days
        add("bad id", "{\"deviceId\":\"bad id\",\"ts\":\"2026-12-10T10:00:00Z\",\"powerW\":1,\"energyWh\":1}");
        add("m1", "2026-12-10T10:00:00Z", 10, 0.1);        // the only valid one

        BatchPlan plan = planner.plan(records);

        assertThat(plan.readings()).hasSize(1);
        assertThat(plan.rejected()).extracting(BatchPlan.Rejected::reason).containsExactly(
                "unparseable_json", "key_device_mismatch", "missing_ts", "invalid_power",
                "invalid_power", "ts_in_future", "ts_too_old", "invalid_device_id");
    }

    @Test
    void emptyBatchProducesEmptyPlan() {
        BatchPlan plan = planner.plan(List.of());
        assertThat(plan.readings()).isEmpty();
        assertThat(plan.devices()).isEmpty();
        assertThat(plan.buckets()).isEmpty();
    }
}
