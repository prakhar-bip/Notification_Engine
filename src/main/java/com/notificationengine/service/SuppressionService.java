package com.notificationengine.service;

import com.notificationengine.model.entity.Suppression;
import com.notificationengine.model.enums.NotificationChannel;
import com.notificationengine.repository.SuppressionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;

/**
 * Suppression List Service.
 * Manages user opt-outs per channel (Email, SMS, Push).
 *
 * SDE DESIGN CHOICE (Cache-Aside + Negative Lookup Caching):
 * - To prevent hammering MySQL for suppression checks on every Kafka message,
 *   we use Redis to cache suppression status.
 * - We cache BOTH positive (is opted out -> "true") and negative (is NOT opted out -> "false") lookups.
 * - Caching negative lookups prevents Cache Penetration, an interview-favorite concept
 *   where attackers or high traffic bypass the cache by querying non-existent keys.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class SuppressionService {

    private static final String CACHE_PREFIX = "suppress:";
    private static final Duration CACHE_TTL = Duration.ofHours(24);

    private final SuppressionRepository suppressionRepository;
    private final StringRedisTemplate redisTemplate;

    /**
     * Check if a user is suppressed for a specific channel.
     * Uses Redis cache-first with MySQL fallback.
     */
    public boolean isSuppressed(String userId, NotificationChannel channel) {
        String cacheKey = getCacheKey(userId, channel);
        String cachedValue = redisTemplate.opsForValue().get(cacheKey);

        if (cachedValue != null) {
            log.debug("Suppression cache hit for user: {}, channel: {} -> {}", userId, channel, cachedValue);
            return "true".equals(cachedValue);
        }

        // Cache miss -> Query MySQL
        boolean isOptedOut = suppressionRepository.existsByUserIdAndChannel(userId, channel);
        
        // Cache the result (even if false, to prevent cache penetration)
        redisTemplate.opsForValue().set(cacheKey, String.valueOf(isOptedOut), CACHE_TTL);
        log.info("Suppression cache miss, fetched from DB for user: {}, channel: {} -> {}", userId, channel, isOptedOut);

        return isOptedOut;
    }

    /**
     * Opt-out (suppress) a user from a channel.
     */
    @Transactional
    public void suppress(String userId, NotificationChannel channel) {
        if (!suppressionRepository.existsByUserIdAndChannel(userId, channel)) {
            suppressionRepository.save(Suppression.builder()
                    .userId(userId)
                    .channel(channel)
                    .build());
        }

        // Update Redis cache
        String cacheKey = getCacheKey(userId, channel);
        redisTemplate.opsForValue().set(cacheKey, "true", CACHE_TTL);
        log.info("User {} opted out from channel: {}", userId, channel);
    }

    /**
     * Opt-in (allow) a user back to a channel.
     */
    @Transactional
    public void allow(String userId, NotificationChannel channel) {
        suppressionRepository.findByUserIdAndChannel(userId, channel)
                .ifPresent(suppressionRepository::delete);

        // Update Redis cache to reflect they are NOT suppressed
        String cacheKey = getCacheKey(userId, channel);
        redisTemplate.opsForValue().set(cacheKey, "false", CACHE_TTL);
        log.info("User {} opted back into channel: {}", userId, channel);
    }

    /**
     * Get all active opt-outs.
     */
    public java.util.List<Suppression> getAll() {
        return suppressionRepository.findAll();
    }

    private String getCacheKey(String userId, NotificationChannel channel) {
        return CACHE_PREFIX + userId + ":" + channel;
    }
}
