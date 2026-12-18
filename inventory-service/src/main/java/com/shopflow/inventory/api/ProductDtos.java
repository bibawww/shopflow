package com.shopflow.inventory.api;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

public final class ProductDtos {

    public record Product(String sku, String name, BigDecimal price, int stock, int version) {
    }

    public record CreateProduct(@NotBlank String sku, @NotBlank String name,
                                @NotNull @DecimalMin("0") BigDecimal price, @Min(0) int stock) {
    }

    /** Client must send the version it has read -> optimistic concurrency control. */
    public record UpdateStock(@Min(0) int stock, int expectedVersion) {
    }

    private ProductDtos() {
    }
}
