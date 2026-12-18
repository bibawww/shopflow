package com.shopflow.common.events;

public final class Topics {
    /** Events produced by order-service. Key = orderId. */
    public static final String ORDER_EVENTS = "orders.events";
    /** Events produced by inventory-service. Key = orderId. */
    public static final String INVENTORY_EVENTS = "inventory.events";
    /** Dead-letter topics (Spring Kafka convention: original topic + ".DLT"). */
    public static final String ORDER_EVENTS_DLT = ORDER_EVENTS + ".DLT";
    public static final String INVENTORY_EVENTS_DLT = INVENTORY_EVENTS + ".DLT";

    private Topics() {
    }
}
