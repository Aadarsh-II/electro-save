package com.electrosave.ingest;

import com.electrosave.common.Topics;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * One Kafka poll = one batch = one MySQL transaction. Offsets are committed by the container
 * only after this method returns, i.e. after the database commit, so a crash replays the batch
 * and the idempotent writes absorb the repeat.
 */
@Component
public class ReadingsListener {

    private final BatchPlanner planner;
    private final ReadingsWriter writer;
    private final CacheRefresher cache;
    private final DeadLetterPublisher deadLetters;
    private final IngestMetrics metrics;

    public ReadingsListener(BatchPlanner planner, ReadingsWriter writer, CacheRefresher cache,
                            DeadLetterPublisher deadLetters, IngestMetrics metrics) {
        this.planner = planner;
        this.writer = writer;
        this.cache = cache;
        this.deadLetters = deadLetters;
        this.metrics = metrics;
    }

    @KafkaListener(id = "readings-ingest", idIsGroup = false, topics = Topics.READINGS)
    public void onBatch(List<ConsumerRecord<String, String>> records) throws Exception {
        long start = System.nanoTime();
        BatchPlan plan = planner.plan(records);
        deadLetters.publish(plan.rejected());

        int newRows = 0;
        if (!plan.readings().isEmpty()) {
            newRows = writer.write(plan).inserted();
            cache.afterCommit(plan);
        }
        metrics.batch(records.size(), plan.readings().size(), plan.inBatchDuplicates(), newRows,
                plan.rejected().size(), Duration.ofNanos(System.nanoTime() - start));
    }
}
