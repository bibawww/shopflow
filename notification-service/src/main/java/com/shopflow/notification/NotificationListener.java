package com.shopflow.notification;

import com.shopflow.common.events.EventEnvelope;
import com.shopflow.common.events.EventTypes;
import com.shopflow.common.events.Payloads;
import com.shopflow.common.events.Topics;
import com.shopflow.common.json.EventCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Pub/sub: this is a DIFFERENT consumer group than inventory-service, so it receives its own copy
 * of every event in orders.events. Start a second instance (SERVER_PORT=8084) and the 3 partitions
 * are re-balanced between the two instances of the "notification-service" group.
 */
@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    public record Notification(String customerId, String message, int partition, long offset, Instant at) {
    }

    private final EventCodec codec;
    private final Deque<Notification> sent = new ConcurrentLinkedDeque<>();
    // in-memory de-duplication (good enough for a stateless "send email" demo)
    private final Set<UUID> seen = ConcurrentHashMap.newKeySet();

    public NotificationListener(EventCodec codec) {
        this.codec = codec;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS, groupId = "notification-service")
    public void onMessage(@Payload String message,
                          @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                          @Header(KafkaHeaders.OFFSET) long offset) {
        EventEnvelope event = codec.decode(message);
        if (!seen.add(event.eventId())) {
            return;
        }
        String text = switch (event.eventType()) {
            case EventTypes.ORDER_CONFIRMED -> {
                var p = codec.payload(event, Payloads.OrderConfirmed.class);
                yield p.customerId() + ": your order " + p.orderId() + " is confirmed, total " + p.totalAmount();
            }
            case EventTypes.ORDER_REJECTED -> {
                var p = codec.payload(event, Payloads.OrderRejected.class);
                yield p.customerId() + ": sorry, order " + p.orderId() + " was rejected (" + p.reason() + ")";
            }
            default -> null;
        };
        if (text == null) {
            return;
        }
        String customer = text.substring(0, text.indexOf(':'));
        sent.addFirst(new Notification(customer, text, partition, offset, Instant.now()));
        while (sent.size() > 200) {
            sent.removeLast();
        }
        log.info("EMAIL [partition {} offset {}] -> {}", partition, offset, text);
    }

    public List<Notification> recent() {
        return Collections.unmodifiableList(new ArrayList<>(sent));
    }
}
