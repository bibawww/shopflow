package com.shopflow.inventory.messaging;

import com.shopflow.common.events.EventEnvelope;
import com.shopflow.common.events.EventTypes;
import com.shopflow.common.events.Topics;
import com.shopflow.common.json.EventCodec;
import com.shopflow.inventory.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final EventCodec codec;
    private final InventoryService inventory;

    public OrderEventsListener(EventCodec codec, InventoryService inventory) {
        this.codec = codec;
        this.inventory = inventory;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS, groupId = "inventory-service")
    public void onMessage(@Payload String message,
                          @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                          @Header(KafkaHeaders.OFFSET) long offset) {
        EventEnvelope event = codec.decode(message);
        log.info("<- {} {} [partition {} offset {}]", Topics.ORDER_EVENTS, event.eventType(), partition, offset);
        if (EventTypes.ORDER_CREATED.equals(event.eventType())) {
            inventory.onOrderCreated(event);
        }
        // OrderConfirmed / OrderRejected are not interesting for inventory -> skipped
    }
}
