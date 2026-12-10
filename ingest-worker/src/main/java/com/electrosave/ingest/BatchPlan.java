package com.electrosave.ingest;

import com.electrosave.common.Reading;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Everything one Kafka batch turns into.
 *
 * @param readings           valid, de-duplicated within the batch, sorted by (device, ts) for a stable lock order
 * @param devices            per-device newest and oldest reading in the batch (for device_state)
 * @param buckets            device-hours whose rollups must be recomputed
 * @param rejected           records that go to the dead-letter topic
 * @param inBatchDuplicates  exact (device, ts) repeats dropped before reaching MySQL
 */
public record BatchPlan(
        List<Reading> readings,
        Collection<DeviceSummary> devices,
        Set<HourBucket> buckets,
        List<Rejected> rejected,
        int inBatchDuplicates) {

    public record DeviceSummary(String deviceId, Reading latest, Instant earliestTs) {
    }

    public record Rejected(ConsumerRecord<String, String> record, String reason) {
    }
}
