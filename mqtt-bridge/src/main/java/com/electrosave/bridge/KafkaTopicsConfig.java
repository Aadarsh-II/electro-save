package com.electrosave.bridge;

import com.electrosave.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class KafkaTopicsConfig {

    @Bean
    NewTopic readingsTopic(BridgeProperties props) {
        return TopicBuilder.name(Topics.READINGS).partitions(props.readingsPartitions()).replicas(1).build();
    }

    @Bean
    NewTopic deadLetterTopic() {
        return TopicBuilder.name(Topics.DEAD_LETTER).partitions(1).replicas(1).build();
    }
}
