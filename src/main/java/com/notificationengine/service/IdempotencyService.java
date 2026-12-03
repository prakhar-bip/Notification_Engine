package com.notificationengine.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Redis-backed idempotency service with resilient in-memory fallback.
 * Prevents duplicate notification sends during consumer retries.
 *
 * Key format: idemp:{idempotencyKey}
 * Value: notification ID (or "processing")
 * TTL: configurable (default 24h)
 */
@Service
@Slf4j
public class IdempotencyService {

    private static final String KEY_PREFIX = "idemp:";
    private static final String PROCESSING = "processing";
    private static final int MAX_LOCAL_ENTRIES = 10_000;

    private final ObjectProvider<StringRedisTemplate> redisTemplateProvider;
    private final boolean redisEnabled;
    private final int ttlHours;
    private final int processingTtlMinutes;

    private final Map<String, LocalEntry> localFallbackStore = new ConcurrentHashMap<>();

    public IdempotencyService(
            ObjectProvider<StringRedisTemplate> redisTemplateProvider,
            @Value("${notification.redis.enabled:true}") boolean redisEnabled,
            @Value("${notification.idempotency.ttl-hours:24}") int ttlHours,
            @Value("${notification.idempotency.processing-ttl-minutes:5}") int processingTtlMinutes) {
        this.redisTemplateProvider = redisTemplateProvider;
        this.redisEnabled = redisEnabled;
        this.ttlHours = ttlHours;
        this.processingTtlMinutes = processingTtlMinutes;
    }

    /**
     * Try to acquire the idempotency lock.
     * Uses short processing TTL for crash resilience.
     */
    public boolean tryAcquire(String idempotencyKey) {
        String key = KEY_PREFIX + idempotencyKey;
        StringRedisTemplate redis = getRedis();

        if (redis != null) {
            try {
                Boolean acquired = redis.opsForValue()
                        .setIfAbsent(key, PROCESSING, Duration.ofMinutes(processingTtlMinutes));
                if (Boolean.TRUE.equals(acquired)) {
                    log.debug("Idempotency lock acquired (Redis) for key: {}", idempotencyKey);
                    return true;
                }
                log.info("Duplicate detected (Redis), skipping key: {}", idempotencyKey);
                return false;
            } catch (Exception e) {
                log.warn("Redis tryAcquire failed, falling back to local store for key {}: {}",
                        idempotencyKey, e.getMessage());
            }
        }

        return tryAcquireLocal(key, idempotencyKey);
    }

    /**
     * Mark key as successfully processed with the notification ID (long-term TTL).
     */
    public void markCompleted(String idempotencyKey, Long notificationId) {
        String key = KEY_PREFIX + idempotencyKey;
        StringRedisTemplate redis = getRedis();

        if (redis != null) {
            try {
                redis.opsForValue().set(key, String.valueOf(notificationId), Duration.ofHours(ttlHours));
                log.debug("Idempotency key marked completed (Redis): {} -> {}", idempotencyKey, notificationId);
                return;
            } catch (Exception e) {
                log.warn("Redis markCompleted failed for key {}: {}", idempotencyKey, e.getMessage());
            }
        }

        putLocal(key, String.valueOf(notificationId), Duration.ofHours(ttlHours));
    }

    /**
     * Release the lock on failure so it can be retried.
     */
    public void release(String idempotencyKey) {
        String key = KEY_PREFIX + idempotencyKey;
        StringRedisTemplate redis = getRedis();

        if (redis != null) {
            try {
                redis.delete(key);
                log.debug("Idempotency key released (Redis): {}", idempotencyKey);
            } catch (Exception e) {
                log.warn("Redis release failed for key {}: {}", idempotencyKey, e.getMessage());
            }
        }

        localFallbackStore.remove(key);
    }

    /**
     * Check if a key has already been processed.
     */
    public boolean isProcessed(String idempotencyKey) {
        String key = KEY_PREFIX + idempotencyKey;
        StringRedisTemplate redis = getRedis();

        if (redis != null) {
            try {
                String value = redis.opsForValue().get(key);
                return value != null && !PROCESSING.equals(value);
            } catch (Exception e) {
                log.warn("Redis isProcessed failed for key {}: {}", idempotencyKey, e.getMessage());
            }
        }

        LocalEntry entry = localFallbackStore.get(key);
        if (entry == null || entry.isExpired()) {
            localFallbackStore.remove(key);
            return false;
        }
        return !PROCESSING.equals(entry.value());
    }

    private StringRedisTemplate getRedis() {
        return redisEnabled ? redisTemplateProvider.getIfAvailable() : null;
    }

    private boolean tryAcquireLocal(String key, String idempotencyKey) {
        cleanupIfOversized();
        Instant now = Instant.now();
        Instant expiresAt = now.plus(Duration.ofMinutes(processingTtlMinutes));
        boolean[] acquired = {false};

        localFallbackStore.compute(key, (k, existing) -> {
            if (existing == null || existing.isExpired(now)) {
                acquired[0] = true;
                return new LocalEntry(PROCESSING, expiresAt);
            }
            return existing;
        });

        if (!acquired[0]) {
            log.info("Duplicate detected (local fallback), skipping key: {}", idempotencyKey);
        }
        return acquired[0];
    }

    private void putLocal(String key, String value, Duration ttl) {
        cleanupIfOversized();
        localFallbackStore.put(key, new LocalEntry(value, Instant.now().plus(ttl)));
    }

    private void cleanupIfOversized() {
        if (localFallbackStore.size() > MAX_LOCAL_ENTRIES) {
            Instant now = Instant.now();
            localFallbackStore.entrySet().removeIf(e -> e.getValue().isExpired(now));
            if (localFallbackStore.size() > MAX_LOCAL_ENTRIES) {
                localFallbackStore.clear();
            }
        }
    }

    private record LocalEntry(String value, Instant expiresAt) {
        boolean isExpired() {
            return isExpired(Instant.now());
        }

        boolean isExpired(Instant now) {
            return now.isAfter(expiresAt);
        }
    }
}
