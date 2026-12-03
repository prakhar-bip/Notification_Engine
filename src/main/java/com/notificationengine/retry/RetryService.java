package com.notificationengine.retry;

import com.notificationengine.model.dto.NotificationEvent;
import com.notificationengine.model.entity.Notification;
import com.notificationengine.model.enums.NotificationStatus;
import com.notificationengine.queue.NotificationEventBus;
import com.notificationengine.repository.NotificationRepository;
import com.notificationengine.service.DeliveryStatusService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * Handles retry logic with exponential backoff and Dead Letter Queue routing.
 *
 * Strategy:
 *  - On failure, increment retry count
 *  - Transition DISPATCHED -> QUEUED with nextRetryAt = now + initialInterval * multiplier^(attempt - 1)
 *  - If max retries exceeded -> transition DISPATCHED -> FAILED and route to DLQ
 */
@Service
@Slf4j
public class RetryService {

    @Value("${notification.retry.max-attempts:5}")
    private int maxAttempts;

    @Value("${notification.retry.initial-interval-ms:1000}")
    private long initialIntervalMs;

    @Value("${notification.retry.multiplier:2.0}")
    private double multiplier;

    @Value("${notification.retry.max-interval-ms:60000}")
    private long maxIntervalMs;

    private final NotificationRepository notificationRepository;
    private final DeliveryStatusService deliveryStatusService;
    private final NotificationEventBus eventBus;
    private final Counter retryCounter;

    public RetryService(
            NotificationRepository notificationRepository,
            DeliveryStatusService deliveryStatusService,
            NotificationEventBus eventBus,
            MeterRegistry meterRegistry) {
        this.notificationRepository = notificationRepository;
        this.deliveryStatusService = deliveryStatusService;
        this.eventBus = eventBus;
        this.retryCounter = Counter.builder("notification.retry.count").register(meterRegistry);
    }

    /**
     * Handle a failed dispatch. Either schedule exponential-backoff retry or route to DLQ.
     *
     * @return true if scheduled for retry, false if sent to DLQ
     */
    @Transactional
    public boolean handleFailure(NotificationEvent event, String errorMessage) {
        Long notificationId = event.getNotificationId();
        Notification notification = notificationRepository.findById(notificationId).orElse(null);
        if (notification == null) {
            log.warn("Cannot schedule retry: notification {} not found", notificationId);
            return false;
        }

        int currentRetry = notification.getRetryCount() != null ? notification.getRetryCount() : 0;
        int effectiveMax = notification.getMaxRetries() != null ? notification.getMaxRetries() : maxAttempts;

        if (currentRetry >= effectiveMax) {
            routeToDlq(event, errorMessage);
            return false;
        }

        int nextRetry = currentRetry + 1;
        long delayMs = computeBackoff(nextRetry);
        LocalDateTime nextRetryAt = LocalDateTime.now().plusNanos(delayMs * 1_000_000);

        if (notification.getStatus() == NotificationStatus.DISPATCHED) {
            deliveryStatusService.transition(
                    notificationId,
                    NotificationStatus.QUEUED,
                    String.format("Retry %d/%d scheduled in %dms | Error: %s",
                            nextRetry, effectiveMax, delayMs, errorMessage)
            );
            notification = notificationRepository.findById(notificationId).orElse(notification);
        }

        notification.setRetryCount(nextRetry);
        notification.setNextRetryAt(nextRetryAt);
        notification.setLastError(errorMessage);
        Notification saved = notificationRepository.save(notification);
        deliveryStatusService.cacheNotificationStatus(saved);

        log.warn("Scheduling retry {}/{} for notification {} in {}ms | Error: {}",
                nextRetry, effectiveMax, notificationId, delayMs, errorMessage);

        retryCounter.increment();
        return true;
    }

    private void routeToDlq(NotificationEvent event, String errorMessage) {
        log.error("Max retries exhausted for notification {}. Routing to DLQ. Error: {}",
                event.getNotificationId(), errorMessage);

        deliveryStatusService.transition(
                event.getNotificationId(),
                NotificationStatus.FAILED,
                "Max retries exhausted: " + errorMessage
        );

        eventBus.publishToDlq(event);
    }

    /**
     * Compute exponential backoff delay: min(initialInterval * multiplier^(attempt - 1), maxInterval).
     */
    long computeBackoff(int retryAttempt) {
        long delay = (long) (initialIntervalMs * Math.pow(multiplier, retryAttempt - 1));
        return Math.min(delay, maxIntervalMs);
    }
}
