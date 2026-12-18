package com.shopflow.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;

/** Stateless consumer: no database (outbox disabled via shopflow.outbox.enabled=false). */
@SpringBootApplication(scanBasePackages = "com.shopflow", exclude = DataSourceAutoConfiguration.class)
public class NotificationServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
