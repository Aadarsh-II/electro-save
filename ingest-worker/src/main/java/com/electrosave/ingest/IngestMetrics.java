package com.electrosave.ingest;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Counters exposed at /actuator/metrics/electrosave.ingest.* and summarised in the log. */
@Component
public class IngestMetrics {

    private static final Logger log = LoggerFactory.getLogger(IngestMetrics.class);

    private final Counter received;
    private final Counter inserted;
    private final Counter duplicates;
    private final Counter rejected;
    private final Counter cacheFailures;
    private final Timer batchTimer;

    public IngestMetrics(MeterRegistry registry) {
        this.received = registry.counter("electrosave.ingest.received");
        this.inserted = registry.counter("electrosave.ingest.inserted");
        this.duplicates = registry.counter("electrosave.ingest.duplicates");
        this.rejected = registry.counter("electrosave.ingest.rejected");
        this.cacheFailures = registry.counter("electrosave.ingest.cache.failures");
        this.batchTimer = Timer.builder("electrosave.ingest.batch").register(registry);
    }

    /**
     * @param validUnique readings that reached MySQL after in-batch dedupe
     * @param newRows     rows MySQL actually inserted; the difference is cross-batch duplicates
     */
    public void batch(int records, int validUnique, int inBatchDuplicates, int newRows, int rejectedCount, Duration took) {
        received.increment(records);
        inserted.increment(newRows);
        duplicates.increment(inBatchDuplicates + (validUnique - newRows));
        rejected.increment(rejectedCount);
        batchTimer.record(took);
    }

    public void cacheFailure() {
        cacheFailures.increment();
    }

    @Scheduled(fixedDelayString = "${electrosave.stats-interval:30s}", initialDelayString = "${electrosave.stats-interval:30s}")
    void logStats() {
        log.info("ingest stats: received={} inserted={} duplicates_dropped={} rejected={} batches={} mean_batch_ms={} max_batch_ms={} cache_failures={}",
                (long) received.count(), (long) inserted.count(), (long) duplicates.count(), (long) rejected.count(),
                batchTimer.count(), Math.round(batchTimer.mean(TimeUnit.MILLISECONDS)),
                Math.round(batchTimer.max(TimeUnit.MILLISECONDS)), (long) cacheFailures.count());
    }
}
