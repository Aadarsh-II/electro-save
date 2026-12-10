package com.electrosave.ingest;

import com.electrosave.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
class KafkaConfig {

    /**
     * Bad data never reaches this handler (the planner dead-letters it), so whatever does reach it is
     * infrastructure trouble: MySQL down, a deadlock, a Kafka hiccup. For those the right answer is to
     * keep retrying the same batch and fall behind (visible as consumer lag) rather than skip readings.
     * The container pauses the consumer between attempts so the group doesn't rebalance.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler() {
        ExponentialBackOff backOff = new ExponentialBackOff(500, 2.0);
        backOff.setMaxInterval(30_000);
        backOff.setMaxElapsedTime(Long.MAX_VALUE);
        return new DefaultErrorHandler(backOff);
    }

    @Bean
    NewTopic deadLetterTopic() {
        return TopicBuilder.name(Topics.DEAD_LETTER).partitions(1).replicas(1).build();
    }
}
