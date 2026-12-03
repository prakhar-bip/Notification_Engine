package com.notificationengine.queue;

import com.notificationengine.model.dto.NotificationEvent;
import com.notificationengine.model.enums.Priority;
import com.notificationengine.service.NotificationProcessor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Priority-tiered in-memory asynchronous queue implementation for single-container
 * free-tier demo deployments where external Kafka is not attached.
 *
 * Uses separate worker pools for HIGH priority (4 threads) and LOW priority (2 threads)
 * and routes every event through the exact same NotificationProcessor pipeline.
 */
@Component
@ConditionalOnProperty(name = "notification.queue.mode", havingValue = "in-memory")
@Slf4j
public class InMemoryEventBus implements NotificationEventBus {

    private final ObjectProvider<NotificationProcessor> processorProvider;
    private final ExecutorService highPriorityPool = Executors.newFixedThreadPool(4);
    private final ExecutorService lowPriorityPool = Executors.newFixedThreadPool(2);
    private final List<NotificationEvent> dlqBuffer = new CopyOnWriteArrayList<>();
    private final Counter publishedCounter;
    private final Counter dlqCounter;

    public InMemoryEventBus(
            ObjectProvider<NotificationProcessor> processorProvider,
            MeterRegistry meterRegistry) {
        this.processorProvider = processorProvider;
        this.publishedCounter = Counter.builder("notification.kafka.published").register(meterRegistry);
        this.dlqCounter = Counter.builder("notification.dlq.count").register(meterRegistry);
        log.info("Initialized priority-tiered InMemoryEventBus (HIGH=4 workers, LOW=2 workers)");
    }

    @Override
    public void publish(NotificationEvent event) {
        Priority priority = event.getPriority() != null ? event.getPriority() : Priority.LOW;
        ExecutorService pool = priority == Priority.HIGH ? highPriorityPool : lowPriorityPool;
        publishedCounter.increment();

        pool.submit(() -> {
            try {
                NotificationProcessor processor = processorProvider.getObject();
                processor.process(event, priority.name());
            } catch (Exception e) {
                log.error("In-memory worker error for notification {}", event.getNotificationId(), e);
            }
        });
    }

    @Override
    public void publishToDlq(NotificationEvent event) {
        if (dlqBuffer.size() >= 200) {
            dlqBuffer.remove(0);
        }
        dlqBuffer.add(event);
        dlqCounter.increment();
        log.warn("[IN-MEMORY DLQ] Parked failed notification: id={}, channel={}, retries={}, recipient={}",
                event.getNotificationId(), event.getChannel(), event.getRetryCount(), event.getRecipient());
    }

    @Override
    public String getMode() {
        return "in-memory";
    }

    @PreDestroy
    public void shutdown() {
        highPriorityPool.shutdown();
        lowPriorityPool.shutdown();
    }
}
