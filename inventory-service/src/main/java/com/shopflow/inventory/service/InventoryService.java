package com.shopflow.inventory.service;

import com.shopflow.common.events.EventEnvelope;
import com.shopflow.common.events.EventTypes;
import com.shopflow.common.events.Payloads;
import com.shopflow.common.events.Topics;
import com.shopflow.common.json.EventCodec;
import com.shopflow.common.outbox.OutboxWriter;
import com.shopflow.common.outbox.ProcessedEventStore;
import com.shopflow.inventory.api.ProductDtos.CreateProduct;
import com.shopflow.inventory.api.ProductDtos.Product;
import com.shopflow.inventory.api.ProductDtos.UpdateStock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private static final RowMapper<Product> PRODUCT = (rs, i) -> new Product(
            rs.getString("sku"), rs.getString("name"), rs.getBigDecimal("price"),
            rs.getInt("stock"), rs.getInt("version"));

    private final JdbcTemplate jdbc;
    private final NamedParameterJdbcTemplate named;
    private final OutboxWriter outbox;
    private final ProcessedEventStore processed;
    private final EventCodec codec;

    public InventoryService(JdbcTemplate jdbc, NamedParameterJdbcTemplate named, OutboxWriter outbox,
                            ProcessedEventStore processed, EventCodec codec) {
        this.jdbc = jdbc;
        this.named = named;
        this.outbox = outbox;
        this.processed = processed;
        this.codec = codec;
    }

    /**
     * Step 2 of the saga. ONE local transaction does all of:
     * idempotency check, row locks, stock decrement, reservation rows, outbox event.
     * <p>
     * Concurrency: {@code SELECT ... FOR UPDATE} takes pessimistic row locks, so two orders for
     * the last item are serialized: the second one waits, then sees stock = 0 and is rejected.
     * Rows are locked in a fixed order (ORDER BY sku) to avoid deadlocks between orders that
     * contain the same products in a different order. All-or-nothing: no partial reservations.
     */
    @Transactional
    public void onOrderCreated(EventEnvelope event) {
        if (!processed.markProcessed(event)) {
            log.info("Duplicate event {} ignored", event.eventId());
            return;
        }
        var order = codec.payload(event, Payloads.OrderCreated.class);
        List<String> skus = order.items().stream().map(Payloads.OrderLine::sku).sorted().toList();

        Map<String, Product> locked = named.query("""
                        SELECT sku, name, price, stock, version FROM products
                        WHERE sku IN (:skus)
                        ORDER BY sku
                        FOR UPDATE
                        """, new MapSqlParameterSource("skus", skus), PRODUCT)
                .stream().collect(Collectors.toMap(Product::sku, Function.identity()));

        String problem = null;
        BigDecimal total = BigDecimal.ZERO;
        for (var line : order.items()) {
            Product p = locked.get(line.sku());
            if (p == null) {
                problem = "Unknown product " + line.sku();
                break;
            }
            if (p.stock() < line.quantity()) {
                problem = "Insufficient stock for " + line.sku() + ": requested " + line.quantity() + ", available " + p.stock();
                break;
            }
            total = total.add(p.price().multiply(BigDecimal.valueOf(line.quantity())));
        }

        if (problem != null) {
            outbox.save(Topics.INVENTORY_EVENTS, codec.wrap(EventTypes.STOCK_REJECTED, order.orderId().toString(),
                    new Payloads.StockRejected(order.orderId(), problem)));
            log.info("Order {} rejected: {}", order.orderId(), problem);
            return;
        }

        for (var line : order.items()) {
            jdbc.update("UPDATE products SET stock = stock - ?, version = version + 1, updated_at = now() WHERE sku = ?",
                    line.quantity(), line.sku());
            jdbc.update("INSERT INTO stock_reservations (order_id, sku, quantity) VALUES (?, ?, ?)",
                    order.orderId(), line.sku(), line.quantity());
        }
        outbox.save(Topics.INVENTORY_EVENTS, codec.wrap(EventTypes.STOCK_RESERVED, order.orderId().toString(),
                new Payloads.StockReserved(order.orderId(), total)));
        log.info("Order {} reserved, total {}", order.orderId(), total);
    }

    @Transactional(readOnly = true)
    public List<Product> all() {
        return jdbc.query("SELECT sku, name, price, stock, version FROM products ORDER BY sku", PRODUCT);
    }

    @Transactional(readOnly = true)
    public Product get(String sku) {
        return jdbc.query("SELECT sku, name, price, stock, version FROM products WHERE sku = ?", PRODUCT, sku)
                .stream().findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No product " + sku));
    }

    @Transactional
    public Product create(CreateProduct c) {
        int n = jdbc.update("""
                INSERT INTO products (sku, name, price, stock) VALUES (?, ?, ?, ?)
                ON CONFLICT (sku) DO NOTHING
                """, c.sku(), c.name(), c.price(), c.stock());
        if (n == 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Product " + c.sku() + " already exists");
        }
        return get(c.sku());
    }

    /**
     * Optimistic concurrency control (compare-and-set): the update succeeds only if nobody changed
     * the row since the client read it. No lock is held while the user is "thinking".
     * Lost update is prevented: the second writer with a stale version gets HTTP 409.
     */
    @Transactional
    public Product updateStock(String sku, UpdateStock u) {
        int n = jdbc.update("""
                UPDATE products SET stock = ?, version = version + 1, updated_at = now()
                WHERE sku = ? AND version = ?
                """, u.stock(), sku, u.expectedVersion());
        if (n == 0) {
            Product current = get(sku); // 404 if missing
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Version conflict: expected " + u.expectedVersion() + " but current is " + current.version());
        }
        return get(sku);
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> reservations(UUID orderId) {
        return jdbc.queryForList("SELECT order_id, sku, quantity, created_at FROM stock_reservations WHERE order_id = ?", orderId);
    }
}
