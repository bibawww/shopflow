package com.shopflow.order.messaging;

import com.shopflow.common.events.EventEnvelope;
import com.shopflow.common.events.Topics;
import com.shopflow.common.json.EventCodec;
import com.shopflow.order.service.OrderService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Consumer group "order-service": the 3 partitions of inventory.events are shared among
 * the instances of this service. Offset is committed only AFTER the DB transaction committed
 * (ack-mode RECORD) -> at-least-once, made safe by idempotency.
 */
@Component
public class InventoryEventsListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventsListener.class);

    private final EventCodec codec;
    private final OrderService orders;

    public InventoryEventsListener(EventCodec codec, OrderService orders) {
        this.codec = codec;
        this.orders = orders;
    }

    @KafkaListener(topics = Topics.INVENTORY_EVENTS, groupId = "order-service")
    public void onMessage(@Payload String message,
                          @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                          @Header(KafkaHeaders.OFFSET) long offset) {
        EventEnvelope event = codec.decode(message);
        log.info("<- {} {} [partition {} offset {}]", Topics.INVENTORY_EVENTS, event.eventType(), partition, offset);
        orders.onInventoryEvent(event);
    }
}
