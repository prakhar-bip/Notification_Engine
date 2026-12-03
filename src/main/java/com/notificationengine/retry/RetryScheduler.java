package com.notificationengine.retry;

import com.notificationengine.model.dto.NotificationEvent;
import com.notificationengine.model.entity.Notification;
import com.notificationengine.model.enums.NotificationStatus;
import com.notificationengine.queue.NotificationEventBus;
import com.notificationengine.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Scheduled task that polls DB for QUEUED notifications due for retry
 * and re-publishes them to the event bus after clearing nextRetryAt.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class RetryScheduler {

    private final NotificationRepository notificationRepository;
    private final NotificationEventBus eventBus;

    @Scheduled(fixedDelayString = "${notification.retry.poll-interval-ms:5000}")
    @Transactional
    public void processRetries() {
        List<Notification> retryable = notificationRepository.findRetryableNotifications(
                NotificationStatus.QUEUED, LocalDateTime.now());

        if (retryable.isEmpty()) {
            return;
        }

        log.info("Found {} notifications due for retry", retryable.size());
        List<NotificationEvent> eventsToPublish = new ArrayList<>();

        for (Notification notification : retryable) {
            notification.setNextRetryAt(null);
            notificationRepository.save(notification);
            eventsToPublish.add(NotificationEvent.from(notification));
            log.info("Claimed notification {} for retry attempt {}",
                    notification.getId(), notification.getRetryCount());
        }

        Runnable publishAction = () -> eventsToPublish.forEach(eventBus::publish);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    publishAction.run();
                }
            });
        } else {
            publishAction.run();
        }
    }
}
