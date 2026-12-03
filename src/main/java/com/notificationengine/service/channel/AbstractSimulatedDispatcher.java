package com.notificationengine.service.channel;

import com.notificationengine.exception.DispatchFailedException;
import com.notificationengine.model.dto.NotificationEvent;
import com.notificationengine.model.enums.NotificationChannel;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;

import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Shared simulation and metrics instrumentation for channel dispatchers.
 */
@Slf4j
public abstract class AbstractSimulatedDispatcher implements ChannelDispatcher {

    private final boolean enabled;
    private final boolean randomFailureEnabled;
    private final int failurePercent;
    private final int minLatencyMs;
    private final int latencyJitterMs;
    private final Counter successCounter;
    private final Counter failureCounter;
    private final Timer dispatchTimer;

    protected AbstractSimulatedDispatcher(
            NotificationChannel channel,
            boolean enabled,
            boolean randomFailureEnabled,
            int failurePercent,
            int minLatencyMs,
            int latencyJitterMs,
            MeterRegistry meterRegistry) {
        this.enabled = enabled;
        this.randomFailureEnabled = randomFailureEnabled;
        this.failurePercent = failurePercent;
        this.minLatencyMs = minLatencyMs;
        this.latencyJitterMs = latencyJitterMs;
        this.successCounter = Counter.builder("notification.dispatch.success")
                .tag("channel", channel.name()).register(meterRegistry);
        this.failureCounter = Counter.builder("notification.dispatch.failure")
                .tag("channel", channel.name()).register(meterRegistry);
        this.dispatchTimer = Timer.builder("notification.dispatch.duration")
                .tag("channel", channel.name()).register(meterRegistry);
    }

    @Override
    public void dispatch(NotificationEvent event) {
        long start = System.nanoTime();
        String channelTag = getChannel().name();

        try {
            log.info("[{}] Sending to: {} | Subject: {} | NotificationId: {}",
                    channelTag, event.getRecipient(), event.getSubject(), event.getNotificationId());

            Thread.sleep(minLatencyMs + ThreadLocalRandom.current().nextInt(Math.max(1, latencyJitterMs)));

            checkSimulatedFailure(event);

            log.info("[{}] Successfully sent to: {} | NotificationId: {}",
                    channelTag, event.getRecipient(), event.getNotificationId());
            successCounter.increment();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failureCounter.increment();
            throw new DispatchFailedException(channelTag + " dispatch interrupted", e, true);
        } catch (RuntimeException e) {
            failureCounter.increment();
            throw new DispatchFailedException(channelTag + " dispatch failed: " + e.getMessage(), e, true);
        } finally {
            dispatchTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    private void checkSimulatedFailure(NotificationEvent event) {
        String recipient = event.getRecipient() != null
                ? event.getRecipient().toLowerCase(Locale.ROOT)
                : "";
        int retryCount = event.getRetryCount() != null ? event.getRetryCount() : 0;

        if (Boolean.TRUE.equals(event.getSimulateFailure())
                || recipient.startsWith("dlq-test")
                || recipient.startsWith("fail@")) {
            throw new RuntimeException(simulatedFailureMessage());
        }

        if (recipient.startsWith("retry-test") && retryCount < 2) {
            throw new RuntimeException("Transient gateway timeout (attempt " + (retryCount + 1) + ")");
        }

        if (randomFailureEnabled && failurePercent > 0
                && ThreadLocalRandom.current().nextInt(100) < failurePercent) {
            throw new RuntimeException(simulatedFailureMessage());
        }
    }

    protected abstract String simulatedFailureMessage();

    @Override
    public boolean isEnabled() {
        return enabled;
    }
}
