package com.shopflow.common.events;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.UUID;

/**
 * Wire format of every event on Kafka (encoded as JSON, UTF-8).
 *
 * <pre>
 * {
 *   "eventId":       "uuid",        // unique id -> used for idempotent consumption
 *   "eventType":     "OrderCreated",
 *   "schemaVersion": 1,             // lets consumers handle old/new payload shapes
 *   "aggregateId":   "order uuid",  // also the Kafka message key -> partitioning & ordering
 *   "occurredAt":    "2026-12-18T10:00:00Z",
 *   "payload":       { ... }        // event specific body
 * }
 * </pre>
 */
public record EventEnvelope(
        UUID eventId,
        String eventType,
        int schemaVersion,
        String aggregateId,
        Instant occurredAt,
        JsonNode payload) {
}
