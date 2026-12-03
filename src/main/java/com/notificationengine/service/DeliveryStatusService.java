package com.notificationengine.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.notificationengine.exception.InvalidStateTransitionException;
import com.notificationengine.model.dto.NotificationResponse;
import com.notificationengine.model.entity.DeliveryAuditLog;
import com.notificationengine.model.entity.Notification;
import com.notificationengine.model.enums.NotificationStatus;
import com.notificationengine.repository.DeliveryAuditLogRepository;
import com.notificationengine.repository.NotificationRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages the notification delivery state machine:
 *   QUEUED → DISPATCHED → DELIVERED
 *     │          │
 *     └──────────└──→ FAILED / QUEUED (retry)
 *
 * Every transition is:
 *  1. Validated against allowed transitions
 *  2. Persisted atomically in DB
 *  3. Audit-logged
 *  4. Cached in Redis (or local cache fallback) for <50ms reads
 */
@Service
@Slf4j
public class DeliveryStatusService {

    private static final String CACHE_PREFIX = "notif:status:";
    private static final Duration CACHE_TTL = Duration.ofMinutes(30);
    private static final int MAX_LOCAL_CACHE_SIZE = 2_000;

    private final NotificationRepository notificationRepository;
    private final DeliveryAuditLogRepository auditLogRepository;
    private final ObjectProvider<RedisTemplate<String, Object>> redisTemplateProvider;
    private final ObjectMapper objectMapper;
    private final boolean redisEnabled;

    private final Map<Long, NotificationResponse> localStatusCache = new ConcurrentHashMap<>();

    public DeliveryStatusService(
            NotificationRepository notificationRepository,
            DeliveryAuditLogRepository auditLogRepository,
            ObjectProvider<RedisTemplate<String, Object>> redisTemplateProvider,
            ObjectMapper objectMapper,
            @Value("${notification.redis.enabled:true}") boolean redisEnabled) {
        this.notificationRepository = notificationRepository;
        this.auditLogRepository = auditLogRepository;
        this.redisTemplateProvider = redisTemplateProvider;
        this.objectMapper = objectMapper;
        this.redisEnabled = redisEnabled;
    }

    /**
     * Transition a notification to a new status with full audit trail.
     */
    @Transactional
    public Notification transition(Long notificationId, NotificationStatus newStatus, String message) {
        Notification notification = notificationRepository.findById(notificationId)
                .orElseThrow(() -> new IllegalArgumentException("Notification not found: " + notificationId));

        NotificationStatus currentStatus = notification.getStatus();

        if (!currentStatus.canTransitionTo(newStatus)) {
            throw new InvalidStateTransitionException(currentStatus, newStatus);
        }

        notification.setStatus(newStatus);
        LocalDateTime now = LocalDateTime.now();

        switch (newStatus) {
            case DISPATCHED -> notification.setDispatchedAt(now);
            case DELIVERED -> {
                notification.setDeliveredAt(now);
                notification.setLastError(null);
            }
            case FAILED -> {
                notification.setFailedAt(now);
                notification.setLastError(message);
            }
            case SUPPRESSED, RATE_LIMITED -> notification.setLastError(message);
            case QUEUED -> notification.setFailedAt(null);
        }
        notification.setUpdatedAt(now);

        Notification saved = notificationRepository.save(notification);

        auditLogRepository.save(DeliveryAuditLog.builder()
                .notificationId(notificationId)
                .previousStatus(currentStatus)
                .newStatus(newStatus)
                .message(message)
                .build());

        cacheNotificationStatus(saved);

        log.info("Notification {} transitioned: {} -> {} | {}",
                notificationId, currentStatus, newStatus, message != null ? message : "");

        return saved;
    }

    /**
     * Get notification status — cache-first with DB fallback.
     */
    public NotificationResponse getStatus(Long notificationId) {
        RedisTemplate<String, Object> redis = getRedis();
        String cacheKey = CACHE_PREFIX + notificationId;

        if (redis != null) {
            try {
                Object cached = redis.opsForValue().get(cacheKey);
                if (cached != null) {
                    return objectMapper.convertValue(cached, NotificationResponse.class);
                }
            } catch (Exception e) {
                log.warn("Redis cache read failed for notification {}, falling back to DB: {}",
                        notificationId, e.getMessage());
            }
        } else {
            NotificationResponse localHit = localStatusCache.get(notificationId);
            if (localHit != null) {
                return localHit;
            }
        }

        Notification notification = notificationRepository.findById(notificationId)
                .orElseThrow(() -> new IllegalArgumentException("Notification not found: " + notificationId));

        NotificationResponse response = toResponse(notification);
        cacheNotificationStatus(notification);
        return response;
    }

    /**
     * Get status by idempotency key.
     */
    public NotificationResponse getStatusByIdempotencyKey(String idempotencyKey) {
        Notification notification = notificationRepository.findByIdempotencyKey(idempotencyKey)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Notification not found with key: " + idempotencyKey));
        return toResponse(notification);
    }

    public void cacheNotificationStatus(Notification notification) {
        NotificationResponse response = toResponse(notification);
        RedisTemplate<String, Object> redis = getRedis();

        if (redis != null) {
            try {
                String cacheKey = CACHE_PREFIX + notification.getId();
                redis.opsForValue().set(cacheKey, response, CACHE_TTL);
                return;
            } catch (Exception e) {
                log.warn("Failed to cache notification status in Redis ({}): {}",
                        notification.getId(), e.getMessage());
            }
        }

        if (localStatusCache.size() > MAX_LOCAL_CACHE_SIZE) {
            localStatusCache.clear();
        }
        localStatusCache.put(notification.getId(), response);
    }

    private RedisTemplate<String, Object> getRedis() {
        return redisEnabled ? redisTemplateProvider.getIfAvailable() : null;
    }

    public static NotificationResponse toResponse(Notification n) {
        return NotificationResponse.builder()
                .id(n.getId())
                .idempotencyKey(n.getIdempotencyKey())
                .userId(n.getUserId())
                .channel(n.getChannel())
                .priority(n.getPriority())
                .status(n.getStatus())
                .recipient(n.getRecipient())
                .retryCount(n.getRetryCount())
                .maxRetries(n.getMaxRetries())
                .lastError(n.getLastError())
                .dispatchedAt(n.getDispatchedAt())
                .deliveredAt(n.getDeliveredAt())
                .failedAt(n.getFailedAt())
                .createdAt(n.getCreatedAt())
                .build();
    }
}
