package com.shopflow.common.json;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.shopflow.common.events.EventEnvelope;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Encoding / decoding of events (JSON text).
 * <ul>
 *   <li>Dates are written as ISO-8601 strings, not epoch numbers (human readable, language neutral).</li>
 *   <li>Unknown fields are IGNORED on read -> a newer producer may add fields without breaking
 *       older consumers (forward compatibility). Missing fields become null/0 -> older producers
 *       do not break newer consumers (backward compatibility).</li>
 * </ul>
 */
@Component
public class EventCodec {

    public static final int CURRENT_SCHEMA_VERSION = 1;

    private final ObjectMapper mapper = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public EventEnvelope wrap(String eventType, String aggregateId, Object payload) {
        return new EventEnvelope(UUID.randomUUID(), eventType, CURRENT_SCHEMA_VERSION,
                aggregateId, Instant.now(), mapper.valueToTree(payload));
    }

    public String encode(EventEnvelope envelope) {
        try {
            return mapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot encode event", e);
        }
    }

    public EventEnvelope decode(String json) {
        try {
            EventEnvelope env = mapper.readValue(json, EventEnvelope.class);
            if (env.eventId() == null || env.eventType() == null) {
                throw new EventDecodingException("Envelope without eventId/eventType: " + json, null);
            }
            return env;
        } catch (JsonProcessingException e) {
            throw new EventDecodingException("Malformed event: " + json, e);
        }
    }

    public <T> T payload(EventEnvelope envelope, Class<T> type) {
        try {
            return mapper.treeToValue(envelope.payload(), type);
        } catch (JsonProcessingException e) {
            throw new EventDecodingException("Bad payload for " + envelope.eventType(), e);
        }
    }
}
