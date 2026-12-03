package com.notificationengine.service;

import com.notificationengine.model.entity.Suppression;
import com.notificationengine.model.enums.NotificationChannel;
import com.notificationengine.repository.SuppressionRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Suppression List Service.
 * Manages user opt-outs per channel (Email, SMS, Push).
 *
 * Uses Cache-Aside + Negative Lookup Caching ("true" / "false") in Redis
 * with graceful DB/in-memory fallback when Redis is disabled or unavailable.
 */
@Service
@Slf4j
public class SuppressionService {

    private static final String CACHE_PREFIX = "suppress:";
    private static final Duration CACHE_TTL = Duration.ofHours(24);

    private final SuppressionRepository suppressionRepository;
    private final ObjectProvider<StringRedisTemplate> redisTemplateProvider;
    private final boolean redisEnabled;
    private final Map<String, Boolean> localCache = new ConcurrentHashMap<>();

    public SuppressionService(
            SuppressionRepository suppressionRepository,
            ObjectProvider<StringRedisTemplate> redisTemplateProvider,
            @Value("${notification.redis.enabled:true}") boolean redisEnabled) {
        this.suppressionRepository = suppressionRepository;
        this.redisTemplateProvider = redisTemplateProvider;
        this.redisEnabled = redisEnabled;
    }

    /**
     * Check if a user is suppressed for a specific channel.
     * Uses Redis cache-first with database fallback.
     */
    public boolean isSuppressed(String userId, NotificationChannel channel) {
        String cacheKey = getCacheKey(userId, channel);
        StringRedisTemplate redis = getRedis();

        if (redis != null) {
            try {
                String cachedValue = redis.opsForValue().get(cacheKey);
                if (cachedValue != null) {
                    log.debug("Suppression cache hit (Redis) for user: {}, channel: {} -> {}",
                            userId, channel, cachedValue);
                    return "true".equals(cachedValue);
                }
            } catch (Exception e) {
                log.warn("Redis suppression read failed, falling back to DB for user {}: {}",
                        userId, e.getMessage());
            }
        } else {
            Boolean localHit = localCache.get(cacheKey);
            if (localHit != null) {
                return localHit;
            }
        }

        // Cache miss -> Query DB
        boolean isOptedOut = suppressionRepository.existsByUserIdAndChannel(userId, channel);

        // Cache positive & negative lookup to prevent cache penetration
        if (redis != null) {
            try {
                redis.opsForValue().set(cacheKey, String.valueOf(isOptedOut), CACHE_TTL);
            } catch (Exception e) {
                log.warn("Redis suppression write failed for user {}: {}", userId, e.getMessage());
            }
        } else {
            localCache.put(cacheKey, isOptedOut);
        }

        log.info("Suppression cache miss, fetched from DB for user: {}, channel: {} -> {}",
                userId, channel, isOptedOut);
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

        String cacheKey = getCacheKey(userId, channel);
        localCache.put(cacheKey, true);

        StringRedisTemplate redis = getRedis();
        if (redis != null) {
            try {
                redis.opsForValue().set(cacheKey, "true", CACHE_TTL);
            } catch (Exception e) {
                log.warn("Redis suppression cache update failed on suppress: {}", e.getMessage());
            }
        }
        log.info("User {} opted out from channel: {}", userId, channel);
    }

    /**
     * Opt-in (allow) a user back to a channel.
     */
    @Transactional
    public void allow(String userId, NotificationChannel channel) {
        suppressionRepository.findByUserIdAndChannel(userId, channel)
                .ifPresent(suppressionRepository::delete);

        String cacheKey = getCacheKey(userId, channel);
        localCache.put(cacheKey, false);

        StringRedisTemplate redis = getRedis();
        if (redis != null) {
            try {
                redis.opsForValue().set(cacheKey, "false", CACHE_TTL);
            } catch (Exception e) {
                log.warn("Redis suppression cache update failed on allow: {}", e.getMessage());
            }
        }
        log.info("User {} opted back into channel: {}", userId, channel);
    }

    /**
     * Get all active opt-outs.
     */
    public List<Suppression> getAll() {
        return suppressionRepository.findAll();
    }

    private StringRedisTemplate getRedis() {
        return redisEnabled ? redisTemplateProvider.getIfAvailable() : null;
    }

    private String getCacheKey(String userId, NotificationChannel channel) {
        return CACHE_PREFIX + userId + ":" + channel;
    }
}
