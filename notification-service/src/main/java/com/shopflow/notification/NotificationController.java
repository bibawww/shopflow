package com.shopflow.notification;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
public class NotificationController {

    private final NotificationListener listener;

    public NotificationController(NotificationListener listener) {
        this.listener = listener;
    }

    @GetMapping("/api/notifications")
    public List<NotificationListener.Notification> recent() {
        return listener.recent();
    }
}
