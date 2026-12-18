package com.shopflow.common.outbox;

import com.shopflow.common.events.EventEnvelope;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent consumer. Must be called inside the same transaction that applies the event:
 * either both "event applied" and "event marked processed" commit, or neither does.
 * The PRIMARY KEY on event_id makes a duplicate insert a no-op (ON CONFLICT DO NOTHING),
 * which is also safe when two consumers race on the same event.
 */
@Component
@ConditionalOnProperty(prefix = "shopflow.outbox", name = "enabled", matchIfMissing = true)
public class ProcessedEventStore {

    private final JdbcTemplate jdbc;

    public ProcessedEventStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** @return true if this is the first time we see the event, false if it is a duplicate. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean markProcessed(EventEnvelope event) {
        int inserted = jdbc.update("""
                        INSERT INTO processed_events (event_id, event_type) VALUES (?, ?)
                        ON CONFLICT (event_id) DO NOTHING
                        """,
                event.eventId(), event.eventType());
        return inserted == 1;
    }
}
