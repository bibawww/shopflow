package com.shopflow.common.json;

import com.shopflow.common.events.EventEnvelope;
import com.shopflow.common.events.EventTypes;
import com.shopflow.common.events.Payloads;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventCodecTest {

    private final EventCodec codec = new EventCodec();

    @Test
    void roundTrip() {
        UUID orderId = UUID.randomUUID();
        var payload = new Payloads.OrderCreated(orderId, "alice", List.of(new Payloads.OrderLine("SKU-1", 2)));
        EventEnvelope env = codec.wrap(EventTypes.ORDER_CREATED, orderId.toString(), payload);

        String json = codec.encode(env);
        EventEnvelope decoded = codec.decode(json);

        assertThat(json).contains("\"occurredAt\":\"20"); // ISO-8601 string, not a number
        assertThat(decoded.eventId()).isEqualTo(env.eventId());
        assertThat(codec.payload(decoded, Payloads.OrderCreated.class)).isEqualTo(payload);
    }

    @Test
    void newerProducerWithExtraFieldsIsStillReadable() {
        // schema v2 producer added "currency" and "couponCode" — v1 consumer must ignore them
        String json = """
                {"eventId":"%s","eventType":"StockReserved","schemaVersion":2,"aggregateId":"x",
                 "occurredAt":"2026-12-18T10:00:00Z","traceId":"abc",
                 "payload":{"orderId":"%s","totalAmount":10.50,"currency":"KZT","couponCode":"NY"}}
                """.formatted(UUID.randomUUID(), UUID.randomUUID());

        EventEnvelope env = codec.decode(json);
        var p = codec.payload(env, Payloads.StockReserved.class);

        assertThat(env.schemaVersion()).isEqualTo(2);
        assertThat(p.totalAmount()).isEqualByComparingTo("10.50");
    }

    @Test
    void malformedMessageIsPoison() {
        assertThatThrownBy(() -> codec.decode("not json")).isInstanceOf(EventDecodingException.class);
    }
}
