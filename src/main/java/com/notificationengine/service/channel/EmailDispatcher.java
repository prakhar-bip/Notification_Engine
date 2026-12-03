package com.notificationengine.service.channel;

import com.notificationengine.model.enums.NotificationChannel;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Email channel dispatcher.
 * In production, integrates with SES/SendGrid/Mailgun.
 */
@Component
public class EmailDispatcher extends AbstractSimulatedDispatcher {

    public EmailDispatcher(
            @Value("${notification.channels.email.enabled:true}") boolean enabled,
            @Value("${notification.simulation.random-failure-enabled:true}") boolean randomFailureEnabled,
            @Value("${notification.simulation.email-failure-percent:5}") int failurePercent,
            MeterRegistry meterRegistry) {
        super(NotificationChannel.EMAIL, enabled, randomFailureEnabled, failurePercent, 50, 150, meterRegistry);
    }

    @Override
    public NotificationChannel getChannel() {
        return NotificationChannel.EMAIL;
    }

    @Override
    protected String simulatedFailureMessage() {
        return "SMTP connection timeout";
    }
}
