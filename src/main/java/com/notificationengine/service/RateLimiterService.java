package com.notificationengine.service;

import com.notificationengine.model.enums.NotificationChannel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Redis-backed Sliding Window Rate Limiter.
 *
 * SDE DESIGN CHOICE (Sliding Window Algorithm):
 * - To prevent spamming users with too many notifications on specific channels (like SMS),
 *   we implement a sliding window rate limiter using Redis Sorted Sets (ZSETs).
 * - Unlike a fixed window rate limiter (which can suffer from traffic bursts at window boundaries),
 *   the sliding window tracks the exact timestamp of every request.
 * - Key: rate:{userId}:{channel}
 * - Value & Score: Epoch timestamp in milliseconds.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class RateLimiterService {

    private static final String KEY_PREFIX = "rate:";

    private final StringRedisTemplate redisTemplate;

    @Value("${notification.rate-limit.enabled:true}")
    private boolean enabled;

    // Email limits
    @Value("${notification.rate-limit.channels.email.limit:5}")
    private int emailLimit;
    @Value("${notification.rate-limit.channels.email.window-seconds:60}")
    private int emailWindowSeconds;

    // SMS limits
    @Value("${notification.rate-limit.channels.sms.limit:2}")
    private int smsLimit;
    @Value("${notification.rate-limit.channels.sms.window-seconds:60}")
    private int smsWindowSeconds;

    // Push limits
    @Value("${notification.rate-limit.channels.push.limit:10}")
    private int pushLimit;
    @Value("${notification.rate-limit.channels.push.window-seconds:60}")
    private int pushWindowSeconds;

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

        try {
            // Step 1: Remove timestamps older than the sliding window boundary
            redisTemplate.opsForZSet().removeRangeByScore(key, 0, windowStart);

            // Step 2: Get count of requests within the window
            Long currentRequests = redisTemplate.opsForZSet().zCard(key);

            if (currentRequests != null && currentRequests >= limit) {
                log.warn("Rate limit exceeded for user: {}, channel: {} | limit: {} per {}s",
                        userId, channel, limit, windowSeconds);
                return false;
            }

            // Step 3: Record current request timestamp
            redisTemplate.opsForZSet().add(key, String.valueOf(now), now);

            // Step 4: Keep the key alive only for the duration of the window
            redisTemplate.expire(key, Duration.ofSeconds(windowSeconds));

            log.debug("Rate limit checked for user: {} | channel: {} | count: {}/{}",
                    userId, channel, (currentRequests != null ? currentRequests + 1 : 1), limit);
            return true;

        } catch (Exception e) {
            // Fail open in case of Redis issues so notifications are not dropped due to infrastructure failures
            log.error("Redis rate limiter failed, failing open for user: {}, channel: {}", userId, channel, e);
            return true;
        }
    }

    private int getLimit(NotificationChannel channel) {
        return switch (channel) {
            case EMAIL -> emailLimit;
            case SMS   -> smsLimit;
            case PUSH  -> pushLimit;
        };
    }

    private int getWindowSeconds(NotificationChannel channel) {
        return switch (channel) {
            case EMAIL -> emailWindowSeconds;
            case SMS   -> smsWindowSeconds;
            case PUSH  -> pushWindowSeconds;
        };
    }
}
