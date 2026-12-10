package com.electrosave.ingest;

import com.electrosave.common.Topics;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/**
 * Sends rejected records to the dead-letter topic and waits for the acks, so the source offsets
 * are only committed once the bad data is safely parked somewhere inspectable.
 */
@Component
public class DeadLetterPublisher {

    private final KafkaTemplate<String, String> kafka;

    public DeadLetterPublisher(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    public void publish(List<BatchPlan.Rejected> rejected) throws Exception {
        if (rejected.isEmpty()) {
            return;
        }
        List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(rejected.size());
        for (BatchPlan.Rejected r : rejected) {
            ConsumerRecord<String, String> src = r.record();
            var out = new ProducerRecord<>(Topics.DEAD_LETTER, src.key(), src.value());
            out.headers().add("x-error", r.reason().getBytes(StandardCharsets.UTF_8));
            out.headers().add("x-source", "ingest-worker".getBytes(StandardCharsets.UTF_8));
            out.headers().add("x-origin", (src.topic() + "/" + src.partition() + "@" + src.offset()).getBytes(StandardCharsets.UTF_8));
            sends.add(kafka.send(out));
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
    }
}
