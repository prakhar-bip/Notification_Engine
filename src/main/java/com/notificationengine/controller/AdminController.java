package com.notificationengine.controller;

import com.notificationengine.model.dto.NotificationEvent;
import com.notificationengine.model.dto.NotificationResponse;
import com.notificationengine.model.entity.DeliveryAuditLog;
import com.notificationengine.model.entity.Notification;
import com.notificationengine.model.enums.NotificationStatus;
import com.notificationengine.queue.NotificationEventBus;
import com.notificationengine.repository.DeliveryAuditLogRepository;
import com.notificationengine.repository.NotificationRepository;
import com.notificationengine.service.DeliveryStatusService;
import com.notificationengine.service.IdempotencyService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/admin")
@Slf4j
public class AdminController {

    private final DeliveryAuditLogRepository auditLogRepository;
    private final NotificationRepository notificationRepository;
    private final DeliveryStatusService deliveryStatusService;
    private final IdempotencyService idempotencyService;
    private final NotificationEventBus eventBus;
    private final TransactionTemplate transactionTemplate;
    private final DataSource dataSource;
    private final ObjectProvider<RedisConnectionFactory> redisConnectionFactoryProvider;
    private final boolean redisEnabled;

    public AdminController(
            DeliveryAuditLogRepository auditLogRepository,
            NotificationRepository notificationRepository,
            DeliveryStatusService deliveryStatusService,
            IdempotencyService idempotencyService,
            NotificationEventBus eventBus,
            TransactionTemplate transactionTemplate,
            DataSource dataSource,
            ObjectProvider<RedisConnectionFactory> redisConnectionFactoryProvider,
            @Value("${notification.redis.enabled:true}") boolean redisEnabled) {
        this.auditLogRepository = auditLogRepository;
        this.notificationRepository = notificationRepository;
        this.deliveryStatusService = deliveryStatusService;
        this.idempotencyService = idempotencyService;
        this.eventBus = eventBus;
        this.transactionTemplate = transactionTemplate;
        this.dataSource = dataSource;
        this.redisConnectionFactoryProvider = redisConnectionFactoryProvider;
        this.redisEnabled = redisEnabled;
    }

    /**
     * Get the full delivery audit trail for a notification.
     */
    @GetMapping("/audit/{notificationId}")
    public ResponseEntity<List<DeliveryAuditLog>> getAuditTrail(@PathVariable Long notificationId) {
        List<DeliveryAuditLog> logs = auditLogRepository
                .findByNotificationIdOrderByCreatedAtAsc(notificationId);
        return ResponseEntity.ok(logs);
    }

    /**
     * Manually reprocess a FAILED notification (from DLQ) back into the delivery pipeline.
     * Optionally accepts a corrected recipient address.
     */
    @PostMapping("/notifications/{notificationId}/reprocess")
    public ResponseEntity<NotificationResponse> reprocessFailedNotification(
            @PathVariable Long notificationId,
            @RequestParam(required = false) String recipient) {

        Notification updated = transactionTemplate.execute(status -> {
            Notification notification = notificationRepository.findById(notificationId)
                    .orElseThrow(() -> new IllegalArgumentException("Notification not found: " + notificationId));

            if (notification.getStatus() != NotificationStatus.FAILED) {
                throw new IllegalStateException(
                        "Only FAILED notifications can be reprocessed (current status: " + notification.getStatus() + ")");
            }

            if (recipient != null && !recipient.isBlank()) {
                notification.setRecipient(recipient.trim());
            }
            notification.setRetryCount(0);
            notification.setNextRetryAt(null);
            notification.setLastError(null);
            notificationRepository.save(notification);

            String note = (recipient != null && !recipient.isBlank())
                    ? "Manual DLQ reprocess triggered with updated recipient: " + recipient.trim()
                    : "Manual DLQ reprocess triggered";
            return deliveryStatusService.transition(notificationId, NotificationStatus.QUEUED, note);
        });

        if (updated == null) {
            throw new IllegalStateException("Failed to reprocess notification " + notificationId);
        }

        idempotencyService.release(updated.getIdempotencyKey());
        eventBus.publish(NotificationEvent.from(updated, false));
        log.info("Reprocessed FAILED notification {} back into {} queue", notificationId, eventBus.getMode());

        return ResponseEntity.accepted().body(DeliveryStatusService.toResponse(updated));
    }

    /**
     * Enriched liveness & infrastructure check.
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", "UP");
        body.put("service", "notification-engine");
        body.put("timestamp", LocalDateTime.now().toString());
        body.put("queueMode", eventBus.getMode());
        body.put("database", detectDatabaseProduct());
        body.put("cacheMode", resolveCacheStatus());
        return ResponseEntity.ok(body);
    }

    private String detectDatabaseProduct() {
        try (Connection conn = dataSource.getConnection()) {
            return conn.getMetaData().getDatabaseProductName();
        } catch (Exception e) {
            return "Unavailable";
        }
    }

    private String resolveCacheStatus() {
        if (!redisEnabled) {
            return "In-Memory Fallback";
        }
        RedisConnectionFactory factory = redisConnectionFactoryProvider.getIfAvailable();
        if (factory == null) {
            return "In-Memory Fallback";
        }
        try (var conn = factory.getConnection()) {
            String pong = conn.ping();
            return "PONG".equalsIgnoreCase(pong) ? "Redis Connected" : "Redis (" + pong + ")";
        } catch (Exception e) {
            return "Redis Degraded (Fallback Active)";
        }
    }
}
