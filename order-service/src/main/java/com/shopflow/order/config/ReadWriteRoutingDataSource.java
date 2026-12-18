package com.shopflow.order.config;

import org.springframework.jdbc.datasource.lookup.AbstractRoutingDataSource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Routes each connection request either to the PRIMARY (leader) or to the REPLICA (follower):
 * <ul>
 *   <li>{@code @Transactional(readOnly = true)} -> replica (scales reads, may be slightly stale)</li>
 *   <li>everything else (writes, outbox, consumers) -> primary</li>
 * </ul>
 */
public class ReadWriteRoutingDataSource extends AbstractRoutingDataSource {

    public static final String PRIMARY = "primary";
    public static final String REPLICA = "replica";

    @Override
    protected Object determineCurrentLookupKey() {
        return TransactionSynchronizationManager.isCurrentTransactionReadOnly() ? REPLICA : PRIMARY;
    }
}
