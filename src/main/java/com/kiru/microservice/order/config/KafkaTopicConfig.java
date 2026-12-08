package com.kiru.microservice.order.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic orderPlacedTopic(
            @Value("${app.kafka.topic.order-placed.partitions:3}") int partitions,
            @Value("${app.kafka.topic.order-placed.replication-factor:1}") int replicationFactor,
            @Value("${app.kafka.topic.order-placed.min-insync-replicas:1}") int minInSyncReplicas) {
        return TopicBuilder.name("order-placed-topic")
                .partitions(partitions)
                .replicas(replicationFactor)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, Integer.toString(minInSyncReplicas))
                .build();
    }
}
