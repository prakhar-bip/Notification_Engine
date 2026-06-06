package com.notificationengine.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Redis-backed idempotency service.
 * Prevents duplicate notification sends during consumer retries.
 *
 * Key format: idemp:{idempotencyKey}
 * Value: notification ID (or "processing")
 * TTL: configurable (default 24h)
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class IdempotencyService {

    private static final String KEY_PREFIX = "idemp:";
    private static final String PROCESSING = "processing";

    private final StringRedisTemplate redisTemplate;

    @Value("${notification.idempotency.ttl-hours}")
    private int ttlHours;

    @Value("${notification.idempotency.processing-ttl-minutes}")
    private int processingTtlMinutes;

    /**
     * Try to acquire the idempotency lock.
     * 
     * SDE DESIGN CHOICE (Crash Resilience):
     * - We acquire the lock with a short TTL (e.g., 5 minutes).
     * - If the worker crashes mid-flight, the lock naturally expires in 5 minutes, 
     *   allowing a redelivered Kafka message to be re-processed safely.
     * - If we used a 24-hour TTL here and crashed, the message would be blocked
     *   for 24 hours on redelivery, causing the notification to be permanently lost.
     */
    public boolean tryAcquire(String idempotencyKey) {
        String key = KEY_PREFIX + idempotencyKey;
        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(key, PROCESSING, Duration.ofMinutes(processingTtlMinutes));
        if (Boolean.TRUE.equals(acquired)) {
            log.debug("Idempotency lock acquired (processing state) for key: {}", idempotencyKey);
            return true;
        }
        log.info("Duplicate detected, skipping key: {}", idempotencyKey);
        return false;
    }

    /**
     * Mark key as successfully processed with the notification ID.
     * 
     * SDE DESIGN CHOICE (Long-term Deduplication):
     * - Once processing succeeds, we overwrite the lock value with the notification ID 
     *   and extend the TTL to the full 24 hours.
     * - This ensures long-term deduplication so duplicate requests from clients 
     *   or late redeliveries are safely blocked.
     */
    public void markCompleted(String idempotencyKey, Long notificationId) {
        String key = KEY_PREFIX + idempotencyKey;
        redisTemplate.opsForValue().set(key, String.valueOf(notificationId), Duration.ofHours(ttlHours));
        log.debug("Idempotency key marked completed (long-term cache): {} -> {}", idempotencyKey, notificationId);
    }

    /**
     * Release the lock on failure so it can be retried.
     */
    public void release(String idempotencyKey) {
        String key = KEY_PREFIX + idempotencyKey;
        redisTemplate.delete(key);
        log.debug("Idempotency key released: {}", idempotencyKey);
    }

    /**
     * Check if a key has already been processed.
     */
    public boolean isProcessed(String idempotencyKey) {
        String key = KEY_PREFIX + idempotencyKey;
        String value = redisTemplate.opsForValue().get(key);
        return value != null && !PROCESSING.equals(value);
    }
}
