package com.notificationengine.service;

import com.notificationengine.model.enums.NotificationChannel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Redis-backed Sliding Window Rate Limiter with in-memory sliding window fallback.
 *
 * Uses Redis Sorted Sets (ZSET) with unique member tokens and epoch millisecond scores
 * so even sub-millisecond concurrent bursts are counted accurately.
 */
@Service
@Slf4j
public class RateLimiterService {

    private static final String KEY_PREFIX = "rate:";

    private final ObjectProvider<StringRedisTemplate> redisTemplateProvider;
    private final boolean redisEnabled;
    private final boolean enabled;

    private final int emailLimit;
    private final int emailWindowSeconds;
    private final int smsLimit;
    private final int smsWindowSeconds;
    private final int pushLimit;
    private final int pushWindowSeconds;

    private final Map<String, Deque<Long>> localWindows = new ConcurrentHashMap<>();

    public RateLimiterService(
            ObjectProvider<StringRedisTemplate> redisTemplateProvider,
            @Value("${notification.redis.enabled:true}") boolean redisEnabled,
            @Value("${notification.rate-limit.enabled:true}") boolean enabled,
            @Value("${notification.rate-limit.channels.email.limit:5}") int emailLimit,
            @Value("${notification.rate-limit.channels.email.window-seconds:60}") int emailWindowSeconds,
            @Value("${notification.rate-limit.channels.sms.limit:2}") int smsLimit,
            @Value("${notification.rate-limit.channels.sms.window-seconds:60}") int smsWindowSeconds,
            @Value("${notification.rate-limit.channels.push.limit:10}") int pushLimit,
            @Value("${notification.rate-limit.channels.push.window-seconds:60}") int pushWindowSeconds) {
        this.redisTemplateProvider = redisTemplateProvider;
        this.redisEnabled = redisEnabled;
        this.enabled = enabled;
        this.emailLimit = emailLimit;
        this.emailWindowSeconds = emailWindowSeconds;
        this.smsLimit = smsLimit;
        this.smsWindowSeconds = smsWindowSeconds;
        this.pushLimit = pushLimit;
        this.pushWindowSeconds = pushWindowSeconds;
    }

    /**
     * Check if a user is allowed to receive a notification on a specific channel.
     * Returns true if allowed, false if rate limited.
     */
    public boolean isAllowed(String userId, NotificationChannel channel) {
        if (!enabled) {
            return true;
        }

        int limit = getLimit(channel);
        int windowSeconds = getWindowSeconds(channel);
        String key = KEY_PREFIX + userId + ":" + channel;

        long now = System.currentTimeMillis();
        long windowStart = now - (windowSeconds * 1000L);

        StringRedisTemplate redis = redisEnabled ? redisTemplateProvider.getIfAvailable() : null;
        if (redis != null) {
            try {
                // Step 1: Evict expired timestamps outside the sliding window
                redis.opsForZSet().removeRangeByScore(key, 0, windowStart);

                // Step 2: Count requests within the active window
                Long currentRequests = redis.opsForZSet().zCard(key);

                if (currentRequests != null && currentRequests >= limit) {
                    log.warn("Rate limit exceeded (Redis) for user: {}, channel: {} | limit: {} per {}s",
                            userId, channel, limit, windowSeconds);
                    return false;
                }

                // Step 3: Record unique event member scored by epoch ms
                String member = now + ":" + UUID.randomUUID();
                redis.opsForZSet().add(key, member, now);
                redis.expire(key, Duration.ofSeconds(windowSeconds));

                log.debug("Rate limit checked (Redis) for user: {} | channel: {} | count: {}/{}",
                        userId, channel, (currentRequests != null ? currentRequests + 1 : 1), limit);
                return true;

            } catch (Exception e) {
                // Fail open on transient Redis failure so urgent notifications (e.g. OTPs) aren't lost
                log.error("Redis rate limiter failed, failing open for user: {}, channel: {}",
                        userId, channel, e);
                return true;
            }
        }

        return isAllowedLocal(key, userId, channel, limit, windowSeconds, now, windowStart);
    }

    private boolean isAllowedLocal(String key, String userId, NotificationChannel channel,
                                   int limit, int windowSeconds, long now, long windowStart) {
        Deque<Long> timestamps = localWindows.computeIfAbsent(key, k -> new ArrayDeque<>());
        synchronized (timestamps) {
            while (!timestamps.isEmpty() && timestamps.peekFirst() <= windowStart) {
                timestamps.pollFirst();
            }
            if (timestamps.size() >= limit) {
                log.warn("Rate limit exceeded (in-memory) for user: {}, channel: {} | limit: {} per {}s",
                        userId, channel, limit, windowSeconds);
                return false;
            }
            timestamps.addLast(now);
            return true;
        }
    }

    private int getLimit(NotificationChannel channel) {
        return switch (channel) {
            case EMAIL -> emailLimit;
            case SMS -> smsLimit;
            case PUSH -> pushLimit;
        };
    }

    private int getWindowSeconds(NotificationChannel channel) {
        return switch (channel) {
            case EMAIL -> emailWindowSeconds;
            case SMS -> smsWindowSeconds;
            case PUSH -> pushWindowSeconds;
        };
    }
}
