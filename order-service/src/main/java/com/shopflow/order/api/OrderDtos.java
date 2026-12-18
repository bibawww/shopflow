package com.shopflow.order.api;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class OrderDtos {

    public record CreateOrderRequest(@NotBlank String customerId,
                                     @NotEmpty List<@Valid Item> items) {
    }

    public record Item(@NotBlank String sku, @Min(1) int quantity) {
    }

    public record OrderView(UUID id, String customerId, String status, BigDecimal totalAmount,
                            String rejectReason, int version, Instant createdAt, Instant updatedAt,
                            List<Item> items, String readFrom) {
    }

    public record StatusStats(String status, long orders, BigDecimal revenue) {
    }

    public record PartitionStats(String partition, long rows) {
    }

    private OrderDtos() {
    }
}
