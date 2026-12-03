package com.notificationengine.service.channel;

import com.notificationengine.model.enums.NotificationChannel;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * SMS channel dispatcher.
 * In production, integrates with Twilio/MSG91/Gupshup.
 */
@Component
public class SmsDispatcher extends AbstractSimulatedDispatcher {

    public SmsDispatcher(
            @Value("${notification.channels.sms.enabled:true}") boolean enabled,
            @Value("${notification.simulation.random-failure-enabled:true}") boolean randomFailureEnabled,
            @Value("${notification.simulation.sms-failure-percent:3}") int failurePercent,
            MeterRegistry meterRegistry) {
        super(NotificationChannel.SMS, enabled, randomFailureEnabled, failurePercent, 100, 200, meterRegistry);
    }

    @Override
    public NotificationChannel getChannel() {
        return NotificationChannel.SMS;
    }

    @Override
    protected String simulatedFailureMessage() {
        return "SMS gateway rate limit exceeded";
    }
}
