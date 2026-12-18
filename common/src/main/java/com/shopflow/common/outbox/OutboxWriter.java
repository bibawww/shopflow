package com.shopflow.common.outbox;

import com.shopflow.common.events.EventEnvelope;
import com.shopflow.common.json.EventCodec;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional Outbox – write side.
 * <p>
 * Problem ("dual write"): writing to the DB and publishing to Kafka are two different systems;
 * if the service crashes between them we get either a lost event or an event about data that
 * was never committed. Solution: store the event in an {@code outbox} table in the SAME local
 * ACID transaction as the business change. {@link OutboxRelay} publishes it later.
 * <p>
 * {@code Propagation.MANDATORY} => calling this outside a transaction is a programming error.
 */
@Component
@ConditionalOnProperty(prefix = "shopflow.outbox", name = "enabled", matchIfMissing = true)
public class OutboxWriter {

    private final JdbcTemplate jdbc;
    private final EventCodec codec;

    public OutboxWriter(JdbcTemplate jdbc, EventCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void save(String topic, EventEnvelope event) {
        jdbc.update("""
                        INSERT INTO outbox (event_id, topic, msg_key, payload)
                        VALUES (?, ?, ?, ?::jsonb)
                        """,
                event.eventId(), topic, event.aggregateId(), codec.encode(event));
    }
}
