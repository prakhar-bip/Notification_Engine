package com.notificationengine.queue;

import com.notificationengine.model.dto.NotificationEvent;

/**
 * Abstraction over the asynchronous event transport layer.
 * Defaults to Apache Kafka in distributed deployments, with an optional
 * priority-tiered in-memory executor mode for standalone/demo deployments.
 */
public interface NotificationEventBus {

    void publish(NotificationEvent event);

    void publishToDlq(NotificationEvent event);

    String getMode();
}
