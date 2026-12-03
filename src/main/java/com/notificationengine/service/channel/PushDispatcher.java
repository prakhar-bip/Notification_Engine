package com.notificationengine.service.channel;

import com.notificationengine.model.enums.NotificationChannel;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Push notification channel dispatcher.
 * In production, integrates with FCM/APNs.
 */
@Component
public class PushDispatcher extends AbstractSimulatedDispatcher {

    public PushDispatcher(
            @Value("${notification.channels.push.enabled:true}") boolean enabled,
            @Value("${notification.simulation.random-failure-enabled:true}") boolean randomFailureEnabled,
            @Value("${notification.simulation.push-failure-percent:2}") int failurePercent,
            MeterRegistry meterRegistry) {
        super(NotificationChannel.PUSH, enabled, randomFailureEnabled, failurePercent, 30, 70, meterRegistry);
    }

    @Override
    public NotificationChannel getChannel() {
        return NotificationChannel.PUSH;
    }

    @Override
    protected String simulatedFailureMessage() {
        return "Invalid device token";
    }
}
