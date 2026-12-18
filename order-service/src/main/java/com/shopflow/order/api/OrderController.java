package com.shopflow.order.api;

import com.shopflow.order.api.OrderDtos.CreateOrderRequest;
import com.shopflow.order.api.OrderDtos.OrderView;
import com.shopflow.order.api.OrderDtos.PartitionStats;
import com.shopflow.order.api.OrderDtos.StatusStats;
import com.shopflow.order.service.OrderService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api")
public class OrderController {

    private final OrderService service;

    public OrderController(OrderService service) {
        this.service = service;
    }

    /** 202 Accepted: the order is PENDING, the outcome arrives asynchronously via events. */
    @PostMapping("/orders")
    public ResponseEntity<Map<String, Object>> create(@Valid @RequestBody CreateOrderRequest req) {
        UUID id = service.placeOrder(req);
        return ResponseEntity.accepted()
                .location(URI.create("/api/orders/" + id))
                .body(Map.of("orderId", id, "status", "PENDING"));
    }

    /**
     * Default: served by the replica. {@code ?consistency=strong} reads from the primary
     * (read-your-writes) – useful right after POST when the replica might lag.
     */
    @GetMapping("/orders/{id}")
    public OrderView get(@PathVariable UUID id, @RequestParam(defaultValue = "eventual") String consistency) {
        boolean strong = "strong".equalsIgnoreCase(consistency);
        var result = strong ? service.getFromPrimary(id) : readReplicaWithFallback(id);
        return result.orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                "Order not found on " + ("strong".equalsIgnoreCase(consistency) ? "primary" : "replica (try ?consistency=strong)")));
    }

    /** Failure handling: if the follower is down, degrade to the leader instead of failing. */
    private java.util.Optional<OrderView> readReplicaWithFallback(UUID id) {
        try {
            return service.getFromReplica(id);
        } catch (org.springframework.dao.DataAccessException e) {
            return service.getFromPrimary(id).map(o -> new OrderView(o.id(), o.customerId(), o.status(),
                    o.totalAmount(), o.rejectReason(), o.version(), o.createdAt(), o.updatedAt(), o.items(),
                    "primary (replica unavailable)"));
        }
    }

    @GetMapping("/orders")
    public List<OrderView> byCustomer(@RequestParam String customerId) {
        return service.byCustomer(customerId);
    }

    @GetMapping("/orders/stats")
    public List<StatusStats> stats() {
        return service.stats();
    }

    @GetMapping("/admin/partitions")
    public List<PartitionStats> partitions() {
        return service.partitions();
    }

    @GetMapping("/admin/replication")
    public List<Map<String, Object>> replication() {
        return service.replicationStatus();
    }
}
