package com.electrosave.ingest;

import com.electrosave.common.DeviceIds;
import com.electrosave.common.Reading;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/**
 * Turns a raw Kafka batch into a {@link BatchPlan}: parse, validate, dedupe, group.
 * No I/O, so every rule here is covered by plain unit tests.
 */
@Component
public class BatchPlanner {

    private static final Comparator<Reading> BY_DEVICE_THEN_TS =
            Comparator.comparing(Reading::deviceId).thenComparing(Reading::ts);

    private final ObjectMapper mapper;
    private final Clock clock;
    private final IngestProperties props;

    public BatchPlanner(ObjectMapper mapper, Clock clock, IngestProperties props) {
        this.mapper = mapper;
        this.clock = clock;
        this.props = props;
    }

    public BatchPlan plan(List<ConsumerRecord<String, String>> records) {
        Instant now = clock.instant();
        Instant earliestAllowed = now.minus(props.maxLateness());
        Instant latestAllowed = now.plus(props.maxFutureSkew());

        Map<ReadingKey, Reading> unique = new LinkedHashMap<>();
        List<BatchPlan.Rejected> rejected = new ArrayList<>();
        int duplicates = 0;

        for (ConsumerRecord<String, String> record : records) {
            Reading reading;
            try {
                reading = mapper.readValue(record.value(), Reading.class);
            } catch (Exception e) {
                rejected.add(new BatchPlan.Rejected(record, "unparseable_json"));
                continue;
            }
            String reason = validate(record.key(), reading, earliestAllowed, latestAllowed);
            if (reason != null) {
                rejected.add(new BatchPlan.Rejected(record, reason));
                continue;
            }
            // DATETIME(3) keeps milliseconds; truncate so in-batch and in-database dedupe agree.
            reading = reading.withTs(reading.ts().truncatedTo(ChronoUnit.MILLIS));
            if (unique.putIfAbsent(new ReadingKey(reading.deviceId(), reading.ts()), reading) != null) {
                duplicates++;
            }
        }

        List<Reading> readings = new ArrayList<>(unique.values());
        readings.sort(BY_DEVICE_THEN_TS);

        Map<String, BatchPlan.DeviceSummary> devices = new LinkedHashMap<>();
        Set<HourBucket> buckets = new LinkedHashSet<>();
        for (Reading r : readings) {
            buckets.add(HourBucket.of(r.deviceId(), r.ts()));
            // Sorted ascending, so the first reading per device is the earliest and the last is the latest.
            devices.merge(r.deviceId(),
                    new BatchPlan.DeviceSummary(r.deviceId(), r, r.ts()),
                    (existing, next) -> new BatchPlan.DeviceSummary(r.deviceId(), r, existing.earliestTs()));
        }
        return new BatchPlan(readings, devices.values(), buckets, rejected, duplicates);
    }

    /** Returns a rejection reason, or {@code null} when the reading is acceptable. */
    static String validate(String key, Reading r, Instant earliestAllowed, Instant latestAllowed) {
        if (r == null) {
            return "empty_payload";
        }
        if (!DeviceIds.isValid(r.deviceId())) {
            return "invalid_device_id";
        }
        if (key != null && !Objects.equals(key, r.deviceId())) {
            return "key_device_mismatch";
        }
        if (r.ts() == null) {
            return "missing_ts";
        }
        if (r.ts().isAfter(latestAllowed)) {
            return "ts_in_future";
        }
        if (r.ts().isBefore(earliestAllowed)) {
            return "ts_too_old";
        }
        if (!isNonNegativeFinite(r.powerW())) {
            return "invalid_power";
        }
        if (!isNonNegativeFinite(r.energyWh())) {
            return "invalid_energy";
        }
        return null;
    }

    private static boolean isNonNegativeFinite(Double v) {
        return v != null && Double.isFinite(v) && v >= 0;
    }

    private record ReadingKey(String deviceId, Instant ts) {
    }
}
