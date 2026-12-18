package com.shopflow.common.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Transactional Outbox – relay side (polling publisher).
 * <p>
 * Every {@code shopflow.outbox.poll-ms} it locks a batch of unpublished rows with
 * {@code FOR UPDATE SKIP LOCKED} (so several instances of a service never publish the same row
 * concurrently), sends them to Kafka synchronously (acks=all) and marks them published.
 * <p>
 * Guarantee: at-least-once. If the process dies after Kafka acked but before the UPDATE commits,
 * the row is sent again -> consumers must be idempotent (see ProcessedEventStore).
 * If Kafka is down, rows simply stay in the table and are retried: the business transaction
 * (e.g. creating an order) does NOT fail because the broker is unavailable.
 */
@Component
@ConditionalOnProperty(prefix = "shopflow.outbox", name = "enabled", matchIfMissing = true)
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;

    public OutboxRelay(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka, TransactionTemplate tx) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.tx = tx;
    }

    record Row(long id, String topic, String key, String payload) {
    }

    @Scheduled(fixedDelayString = "${shopflow.outbox.poll-ms:300}")
    public void relay() {
        try {
            tx.executeWithoutResult(status -> publishBatch());
        } catch (Exception e) {
            log.warn("Outbox relay failed, will retry: {}", e.getMessage());
        }
    }

    private void publishBatch() {
        List<Row> rows = jdbc.query("""
                        SELECT id, topic, msg_key, payload::text
                        FROM outbox
                        WHERE published_at IS NULL
                        ORDER BY id
                        LIMIT 100
                        FOR UPDATE SKIP LOCKED
                        """,
                (rs, i) -> new Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4)));

        for (Row row : rows) {
            try {
                var result = kafka.send(row.topic(), row.key(), row.payload()).get(10, TimeUnit.SECONDS);
                jdbc.update("UPDATE outbox SET published_at = now() WHERE id = ?", row.id());
                log.info("Outbox -> {} [partition {} offset {}] key={}",
                        row.topic(), result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(), row.key());
            } catch (Exception e) {
                // Stop at the first failure to keep per-key order; already-sent rows are committed.
                log.warn("Kafka unavailable, outbox row {} stays pending: {}", row.id(), e.getMessage());
                return;
            }
        }
    }
}
