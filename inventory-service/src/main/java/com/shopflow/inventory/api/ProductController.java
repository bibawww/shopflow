package com.shopflow.inventory.api;

import com.shopflow.inventory.api.ProductDtos.CreateProduct;
import com.shopflow.inventory.api.ProductDtos.Product;
import com.shopflow.inventory.api.ProductDtos.UpdateStock;
import com.shopflow.inventory.service.InventoryService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api")
public class ProductController {

    private final InventoryService service;

    public ProductController(InventoryService service) {
        this.service = service;
    }

    @GetMapping("/products")
    public List<Product> all() {
        return service.all();
    }

    @GetMapping("/products/{sku}")
    public Product get(@PathVariable String sku) {
        return service.get(sku);
    }

    @PostMapping("/products")
    @ResponseStatus(HttpStatus.CREATED)
    public Product create(@Valid @RequestBody CreateProduct body) {
        return service.create(body);
    }

    @PutMapping("/products/{sku}/stock")
    public Product updateStock(@PathVariable String sku, @Valid @RequestBody UpdateStock body) {
        return service.updateStock(sku, body);
    }

    @GetMapping("/reservations/{orderId}")
    public List<Map<String, Object>> reservations(@PathVariable UUID orderId) {
        return service.reservations(orderId);
    }
}
