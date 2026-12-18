package com.shopflow.order.service;

import com.shopflow.order.api.OrderDtos.Item;
import com.shopflow.order.api.OrderDtos.OrderView;
import com.shopflow.order.api.OrderDtos.PartitionStats;
import com.shopflow.order.api.OrderDtos.StatusStats;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Plain SQL via JdbcTemplate – every query is visible and explainable. */
@Repository
public class OrderRepository {

    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insertOrder(UUID id, String customerId) {
        jdbc.update("INSERT INTO orders (id, customer_id, status) VALUES (?, ?, 'PENDING')", id, customerId);
    }

    public void insertItems(UUID orderId, List<Item> items) {
        jdbc.batchUpdate("INSERT INTO order_items (order_id, sku, quantity) VALUES (?, ?, ?)",
                items, items.size(), (ps, item) -> {
                    ps.setObject(1, orderId);
                    ps.setString(2, item.sku());
                    ps.setInt(3, item.quantity());
                });
    }

    /**
     * State transition guarded by the WHERE clause: only a PENDING order can be confirmed/rejected.
     * Returns the number of rows changed (0 = already handled / wrong state).
     */
    public int confirm(UUID id, BigDecimal total) {
        return jdbc.update("""
                UPDATE orders SET status = 'CONFIRMED', total_amount = ?, version = version + 1, updated_at = now()
                WHERE id = ? AND status = 'PENDING'
                """, total, id);
    }

    public int reject(UUID id, String reason) {
        return jdbc.update("""
                UPDATE orders SET status = 'REJECTED', reject_reason = ?, version = version + 1, updated_at = now()
                WHERE id = ? AND status = 'PENDING'
                """, reason, id);
    }

    public Optional<String> customerOf(UUID id) {
        return jdbc.query("SELECT customer_id FROM orders WHERE id = ?",
                (rs, i) -> rs.getString(1), id).stream().findFirst();
    }

    public Optional<OrderView> find(UUID id, String readFrom) {
        List<Item> items = jdbc.query("SELECT sku, quantity FROM order_items WHERE order_id = ? ORDER BY sku",
                (rs, i) -> new Item(rs.getString(1), rs.getInt(2)), id);
        return jdbc.query("SELECT * FROM orders WHERE id = ?", orderMapper(items, readFrom), id)
                .stream().findFirst();
    }

    public List<OrderView> findByCustomer(String customerId, int limit) {
        return jdbc.query("""
                SELECT * FROM orders WHERE customer_id = ? ORDER BY created_at DESC LIMIT ?
                """, orderMapper(List.of(), "replica"), customerId, limit);
    }

    /** Aggregation query: number of orders and revenue per status. */
    public List<StatusStats> statsByStatus() {
        return jdbc.query("""
                SELECT status, count(*) AS orders, coalesce(sum(total_amount), 0) AS revenue
                FROM orders GROUP BY status ORDER BY status
                """, (rs, i) -> new StatusStats(rs.getString(1), rs.getLong(2), rs.getBigDecimal(3)));
    }

    /** Shows how rows are spread over the hash partitions (tableoid = physical partition). */
    public List<PartitionStats> partitionStats() {
        return jdbc.query("""
                SELECT p.relname AS partition, count(o.id) AS rows
                FROM pg_inherits i
                JOIN pg_class p ON p.oid = i.inhrelid
                LEFT JOIN orders o ON o.tableoid = p.oid
                WHERE i.inhparent = 'orders'::regclass
                GROUP BY p.relname ORDER BY p.relname
                """, (rs, i) -> new PartitionStats(rs.getString(1), rs.getLong(2)));
    }

    /** pg_stat_replication on the leader: one row per connected follower. */
    public List<java.util.Map<String, Object>> replicationStatus() {
        return jdbc.queryForList("""
                SELECT application_name, client_addr::text, state, sync_state,
                       sent_lsn::text, replay_lsn::text,
                       pg_wal_lsn_diff(sent_lsn, replay_lsn) AS lag_bytes,
                       replay_lag::text
                FROM pg_stat_replication
                """);
    }

    private static RowMapper<OrderView> orderMapper(List<Item> items, String readFrom) {
        return (rs, i) -> new OrderView(
                rs.getObject("id", UUID.class),
                rs.getString("customer_id"),
                rs.getString("status"),
                rs.getBigDecimal("total_amount"),
                rs.getString("reject_reason"),
                rs.getInt("version"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant(),
                items,
                readFrom);
    }
}
