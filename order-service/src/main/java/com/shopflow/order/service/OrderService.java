package com.shopflow.order.service;

import com.shopflow.common.events.EventEnvelope;
import com.shopflow.common.events.EventTypes;
import com.shopflow.common.events.Payloads;
import com.shopflow.common.events.Topics;
import com.shopflow.common.json.EventCodec;
import com.shopflow.common.outbox.OutboxWriter;
import com.shopflow.common.outbox.ProcessedEventStore;
import com.shopflow.order.api.OrderDtos.CreateOrderRequest;
import com.shopflow.order.api.OrderDtos.Item;
import com.shopflow.order.api.OrderDtos.OrderView;
import com.shopflow.order.api.OrderDtos.PartitionStats;
import com.shopflow.order.api.OrderDtos.StatusStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Order side of the "place order" SAGA (choreography):
 * <pre>
 *  1. POST /orders        -> order PENDING  + OrderCreated  (one local transaction, via outbox)
 *  2. inventory reserves  -> StockReserved | StockRejected
 *  3. this service        -> order CONFIRMED | REJECTED + OrderConfirmed | OrderRejected
 * </pre>
 * There is no distributed (2PC) transaction: each step is a local ACID transaction and the
 * system becomes consistent eventually.
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository repo;
    private final OutboxWriter outbox;
    private final ProcessedEventStore processed;
    private final EventCodec codec;

    public OrderService(OrderRepository repo, OutboxWriter outbox, ProcessedEventStore processed, EventCodec codec) {
        this.repo = repo;
        this.outbox = outbox;
        this.processed = processed;
        this.codec = codec;
    }

    /** One ACID transaction on the PRIMARY: orders + order_items + outbox row. */
    @Transactional
    public UUID placeOrder(CreateOrderRequest req) {
        UUID orderId = UUID.randomUUID();
        // merge duplicate SKUs, sort for deterministic output
        List<Item> items = req.items().stream()
                .collect(Collectors.groupingBy(Item::sku, Collectors.summingInt(Item::quantity)))
                .entrySet().stream()
                .map(e -> new Item(e.getKey(), e.getValue()))
                .sorted(Comparator.comparing(Item::sku))
                .toList();

        repo.insertOrder(orderId, req.customerId());
        repo.insertItems(orderId, items);

        var payload = new Payloads.OrderCreated(orderId, req.customerId(),
                items.stream().map(i -> new Payloads.OrderLine(i.sku(), i.quantity())).toList());
        outbox.save(Topics.ORDER_EVENTS, codec.wrap(EventTypes.ORDER_CREATED, orderId.toString(), payload));

        log.info("Order {} created for {} (PENDING)", orderId, req.customerId());
        return orderId;
    }

    /** Read from the REPLICA (follower). May lag a few ms behind the primary. */
    @Transactional(readOnly = true)
    public Optional<OrderView> getFromReplica(UUID id) {
        return repo.find(id, "replica");
    }

    /** Read-your-writes: read from the PRIMARY (leader). */
    @Transactional
    public Optional<OrderView> getFromPrimary(UUID id) {
        return repo.find(id, "primary");
    }

    @Transactional(readOnly = true)
    public List<OrderView> byCustomer(String customerId) {
        return repo.findByCustomer(customerId, 50);
    }

    @Transactional(readOnly = true)
    public List<StatusStats> stats() {
        return repo.statsByStatus();
    }

    @Transactional(readOnly = true)
    public List<PartitionStats> partitions() {
        return repo.partitionStats();
    }

    /** Asks the PRIMARY which followers are connected and how far behind they are. */
    @Transactional
    public List<Map<String, Object>> replicationStatus() {
        return repo.replicationStatus();
    }

    /** Step 3 of the saga. Idempotent: duplicates and out-of-state events are ignored. */
    @Transactional
    public void onInventoryEvent(EventEnvelope event) {
        if (!processed.markProcessed(event)) {
            log.info("Duplicate event {} ignored", event.eventId());
            return;
        }
        switch (event.eventType()) {
            case EventTypes.STOCK_RESERVED -> {
                var p = codec.payload(event, Payloads.StockReserved.class);
                if (repo.confirm(p.orderId(), p.totalAmount()) == 1) {
                    String customer = repo.customerOf(p.orderId()).orElseThrow();
                    outbox.save(Topics.ORDER_EVENTS, codec.wrap(EventTypes.ORDER_CONFIRMED, p.orderId().toString(),
                            new Payloads.OrderConfirmed(p.orderId(), customer, p.totalAmount())));
                    log.info("Order {} CONFIRMED, total {}", p.orderId(), p.totalAmount());
                }
            }
            case EventTypes.STOCK_REJECTED -> {
                var p = codec.payload(event, Payloads.StockRejected.class);
                if (repo.reject(p.orderId(), p.reason()) == 1) {
                    String customer = repo.customerOf(p.orderId()).orElseThrow();
                    outbox.save(Topics.ORDER_EVENTS, codec.wrap(EventTypes.ORDER_REJECTED, p.orderId().toString(),
                            new Payloads.OrderRejected(p.orderId(), customer, p.reason())));
                    log.info("Order {} REJECTED: {}", p.orderId(), p.reason());
                }
            }
            default -> log.debug("Ignoring event type {}", event.eventType()); // forward compatible
        }
    }
}
