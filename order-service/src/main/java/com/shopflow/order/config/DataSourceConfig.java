package com.shopflow.order.config;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.LazyConnectionDataSourceProxy;

import javax.sql.DataSource;
import java.util.Map;

/**
 * Leader/follower data source setup.
 * <p>
 * The {@link LazyConnectionDataSourceProxy} is essential: the transaction manager asks for a
 * connection at the START of a transaction, before the read-only flag is visible. The lazy proxy
 * postpones fetching the physical connection until the first SQL statement, when the routing
 * decision can be made correctly.
 */
@Configuration
public class DataSourceConfig {

    @Bean
    public DataSource dataSource(
            @Value("${app.datasource.primary.url}") String primaryUrl,
            @Value("${app.datasource.replica.url}") String replicaUrl,
            @Value("${app.datasource.username}") String user,
            @Value("${app.datasource.password}") String password) {

        HikariDataSource primary = pool("primary-pool", primaryUrl, user, password, false);
        HikariDataSource replica = pool("replica-pool", replicaUrl, user, password, true);

        ReadWriteRoutingDataSource routing = new ReadWriteRoutingDataSource();
        routing.setTargetDataSources(Map.of(
                ReadWriteRoutingDataSource.PRIMARY, primary,
                ReadWriteRoutingDataSource.REPLICA, replica));
        routing.setDefaultTargetDataSource(primary);
        routing.afterPropertiesSet();

        return new LazyConnectionDataSourceProxy(routing);
    }

    private static HikariDataSource pool(String name, String url, String user, String pwd, boolean readOnly) {
        HikariDataSource ds = new HikariDataSource();
        ds.setPoolName(name);
        ds.setJdbcUrl(url);
        ds.setUsername(user);
        ds.setPassword(pwd);
        ds.setReadOnly(readOnly);
        ds.setMaximumPoolSize(10);
        ds.setConnectionTimeout(2000);       // fail fast if a node is down
        ds.setInitializationFailTimeout(-1); // start even if a replica is temporarily down
        return ds;
    }
}
