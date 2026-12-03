package com.notificationengine.service;

import com.notificationengine.exception.DispatchFailedException;
import com.notificationengine.model.dto.NotificationEvent;
import com.notificationengine.model.entity.Notification;
import com.notificationengine.model.enums.NotificationStatus;
import com.notificationengine.repository.NotificationRepository;
import com.notificationengine.retry.RetryService;
import com.notificationengine.service.channel.ChannelDispatcher;
import com.notificationengine.service.channel.ChannelRouter;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Core asynchronous notification processing pipeline shared by Kafka consumers
 * and the standalone priority-tiered executor mode.
 */
@Service
@Slf4j
public class NotificationProcessor {

    private final IdempotencyService idempotencyService;
    private final DeliveryStatusService deliveryStatusService;
    private final ChannelRouter channelRouter;
    private final RetryService retryService;
    private final SuppressionService suppressionService;
    private final RateLimiterService rateLimiterService;
    private final NotificationRepository notificationRepository;
    private final Counter processedCounter;
    private final Counter skippedCounter;
    private final Counter suppressedCounter;
    private final Counter rateLimitedCounter;
    private final Timer processingTimer;

    public NotificationProcessor(
            IdempotencyService idempotencyService,
            DeliveryStatusService deliveryStatusService,
            ChannelRouter channelRouter,
            RetryService retryService,
            SuppressionService suppressionService,
            RateLimiterService rateLimiterService,
            NotificationRepository notificationRepository,
            MeterRegistry meterRegistry) {
        this.idempotencyService = idempotencyService;
        this.deliveryStatusService = deliveryStatusService;
        this.channelRouter = channelRouter;
        this.retryService = retryService;
        this.suppressionService = suppressionService;
        this.rateLimiterService = rateLimiterService;
        this.notificationRepository = notificationRepository;
        this.processedCounter = Counter.builder("notification.consumer.processed").register(meterRegistry);
        this.skippedCounter = Counter.builder("notification.consumer.skipped").register(meterRegistry);
        this.suppressedCounter = Counter.builder("notification.consumer.suppressed").register(meterRegistry);
        this.rateLimitedCounter = Counter.builder("notification.consumer.ratelimited").register(meterRegistry);
        this.processingTimer = Timer.builder("notification.consumer.processing.time").register(meterRegistry);
    }

    public void process(NotificationEvent event, String priorityLabel) {
        long startTime = System.nanoTime();

        log.info("[{}] Processing notification: id={}, channel={}, recipient={}, retry={}",
                priorityLabel, event.getNotificationId(), event.getChannel(),
                event.getRecipient(), event.getRetryCount());

        try {
            // Step 0: Database terminal-state guard (protects against redelivery even if Redis restarted)
            Optional<Notification> currentOpt = notificationRepository.findById(event.getNotificationId());
            if (currentOpt.isEmpty()) {
                log.warn("Notification {} not found in database, skipping", event.getNotificationId());
                return;
            }
            NotificationStatus currentStatus = currentOpt.get().getStatus();
            if (currentStatus == NotificationStatus.DELIVERED
                    || currentStatus == NotificationStatus.SUPPRESSED
                    || currentStatus == NotificationStatus.RATE_LIMITED) {
                log.info("Notification {} already in terminal state {}, skipping duplicate processing",
                        event.getNotificationId(), currentStatus);
                skippedCounter.increment();
                return;
            }

            // Step 1: Idempotency lock
            if (!idempotencyService.tryAcquire(event.getIdempotencyKey())) {
                log.info("Duplicate notification skipped: {}", event.getIdempotencyKey());
                skippedCounter.increment();
                return;
            }

            // Step 1.5: Suppression check (Opt-out List)
            if (suppressionService.isSuppressed(event.getUserId(), event.getChannel())) {
                log.info("Suppression hit: User {} has opted out of channel {}",
                        event.getUserId(), event.getChannel());
                deliveryStatusService.transition(
                        event.getNotificationId(),
                        NotificationStatus.SUPPRESSED,
                        "Delivery suppressed: User opted out of channel " + event.getChannel()
                );
                idempotencyService.markCompleted(event.getIdempotencyKey(), event.getNotificationId());
                suppressedCounter.increment();
                return;
            }

            // Step 1.8: Rate limit check
            if (!rateLimiterService.isAllowed(event.getUserId(), event.getChannel())) {
                log.info("Rate limit hit: User {} exceeded limit for channel {}",
                        event.getUserId(), event.getChannel());
                deliveryStatusService.transition(
                        event.getNotificationId(),
                        NotificationStatus.RATE_LIMITED,
                        "Delivery rate limited: Exceeded channel limit"
                );
                idempotencyService.markCompleted(event.getIdempotencyKey(), event.getNotificationId());
                rateLimitedCounter.increment();
                return;
            }

            // Step 2: Transition QUEUED -> DISPATCHED
            if (currentStatus == NotificationStatus.QUEUED) {
                deliveryStatusService.transition(
                        event.getNotificationId(),
                        NotificationStatus.DISPATCHED,
                        "Dispatching via " + event.getChannel()
                                + (event.getRetryCount() != null && event.getRetryCount() > 0
                                ? " (retry #" + event.getRetryCount() + ")" : "")
                );
            }

            // Step 3: Route to channel and dispatch
            ChannelDispatcher dispatcher = channelRouter.getDispatcher(event.getChannel());
            dispatcher.dispatch(event);

            // Step 4: Success -> DISPATCHED -> DELIVERED
            deliveryStatusService.transition(
                    event.getNotificationId(),
                    NotificationStatus.DELIVERED,
                    "Successfully delivered via " + event.getChannel()
            );

            // Step 5: Mark idempotency as completed (24h TTL)
            idempotencyService.markCompleted(event.getIdempotencyKey(), event.getNotificationId());

            processedCounter.increment();
            log.info("[{}] Notification delivered: id={}, channel={}, recipient={}",
                    priorityLabel, event.getNotificationId(), event.getChannel(), event.getRecipient());

        } catch (DispatchFailedException e) {
            handleDispatchFailure(event, e);
        } catch (Exception e) {
            log.error("Unexpected error processing notification: {}", event.getNotificationId(), e);
            handleDispatchFailure(event,
                    new DispatchFailedException("Unexpected error: " + e.getMessage(), e, true));
        } finally {
            processingTimer.record(System.nanoTime() - startTime, TimeUnit.NANOSECONDS);
        }
    }

    private void handleDispatchFailure(NotificationEvent event, DispatchFailedException e) {
        log.error("Dispatch failed for notification {}: {} (retryable={})",
                event.getNotificationId(), e.getMessage(), e.isRetryable());

        // Release idempotency lock so scheduled retry can re-acquire
        idempotencyService.release(event.getIdempotencyKey());

        if (e.isRetryable()) {
            retryService.handleFailure(event, e.getMessage());
        } else {
            deliveryStatusService.transition(
                    event.getNotificationId(),
                    NotificationStatus.FAILED,
                    "Non-retryable failure: " + e.getMessage()
            );
        }
    }
}
