package com.shopflow.common.events;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/** Event payload contracts shared by producers and consumers. */
public final class Payloads {

    public record OrderLine(String sku, int quantity) {
    }

    /** order-service -> inventory-service: please reserve stock. */
    public record OrderCreated(UUID orderId, String customerId, List<OrderLine> items) {
    }

    /** inventory-service -> order-service: all lines reserved, price computed. */
    public record StockReserved(UUID orderId, BigDecimal totalAmount) {
    }

    /** inventory-service -> order-service: reservation impossible. */
    public record StockRejected(UUID orderId, String reason) {
    }

    /** order-service -> notification-service (and anyone else interested). */
    public record OrderConfirmed(UUID orderId, String customerId, BigDecimal totalAmount) {
    }

    public record OrderRejected(UUID orderId, String customerId, String reason) {
    }

    private Payloads() {
    }
}
