package com.shopflow.common.kafka;

import com.shopflow.common.events.Topics;
import com.shopflow.common.json.EventDecodingException;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Topics are created on startup (idempotent):
 * 3 partitions (parallelism, ordering per key) x replication factor 3, min.insync.replicas=2
 * -> with acks=all a write is acknowledged only when 2 of 3 replicas have it, so the cluster
 * tolerates the loss of one broker without losing acknowledged events.
 */
@Configuration
@EnableScheduling
public class KafkaInfrastructureConfig {

    @Bean
    public KafkaAdmin.NewTopics shopflowTopics() {
        return new KafkaAdmin.NewTopics(
                topic(Topics.ORDER_EVENTS),
                topic(Topics.INVENTORY_EVENTS),
                topic(Topics.ORDER_EVENTS_DLT),
                topic(Topics.INVENTORY_EVENTS_DLT));
    }

    private static org.apache.kafka.clients.admin.NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(3).replicas(3)
                .config("min.insync.replicas", "2")
                .build();
    }

    /**
     * Failure handling for consumers: retry 3 times with 1s back-off (transient failures such as a
     * DB restart), then publish the record to "&lt;topic&gt;.DLT" so one poison message does not block
     * the partition forever. Malformed messages are not retried at all.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        DefaultErrorHandler handler = new DefaultErrorHandler(
                new DeadLetterPublishingRecoverer(template,
                        // same partition number in "<topic>.DLT" (DLT topics also have 3 partitions)
                        (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition())),
                new FixedBackOff(1000L, 3));
        handler.addNotRetryableExceptions(EventDecodingException.class);
        return handler;
    }
}
