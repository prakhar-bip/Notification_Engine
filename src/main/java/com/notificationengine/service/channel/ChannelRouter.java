package com.notificationengine.service.channel;

import com.notificationengine.model.enums.NotificationChannel;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * Routes notification events to the correct channel dispatcher.
 * 
 * SDE DESIGN CHOICE (Strategy Design Pattern):
 * - Instead of using a giant if-else or switch statement to route notifications (e.g. if EMAIL then ... else if SMS then ...),
 *   we use the Strategy Pattern.
 * - This decouples the router logic from the individual channel implementations, satisfying the Open/Closed Principle (OCP).
 *   Adding a new channel (e.g. Slack, WhatsApp) only requires creating a new class implementing ChannelDispatcher;
 *   this Router class remains completely untouched.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class ChannelRouter {

    /**
     * SDE DESIGN CHOICE (Spring Autowiring Lists):
     * - Spring automatically scans all beans implementing the ChannelDispatcher interface 
     *   (EmailDispatcher, SmsDispatcher, PushDispatcher) and injects them as a List here.
     */
    private final List<ChannelDispatcher> dispatchers;
    private final Map<NotificationChannel, ChannelDispatcher> dispatcherMap = new EnumMap<>(NotificationChannel.class);

    /**
     * SDE DESIGN CHOICE (Post-construct registration):
     * - On application startup, we map the list of dispatchers to an EnumMap.
     * - This transforms a O(N) list search into a O(1) map lookup, making routing highly performant.
     */
    @PostConstruct
    public void init() {
        for (ChannelDispatcher dispatcher : dispatchers) {
            dispatcherMap.put(dispatcher.getChannel(), dispatcher);
            log.info("Registered channel dispatcher: {} (enabled={})",
                    dispatcher.getChannel(), dispatcher.isEnabled());
        }
    }

    public ChannelDispatcher getDispatcher(NotificationChannel channel) {
        ChannelDispatcher dispatcher = dispatcherMap.get(channel);
        if (dispatcher == null) {
            throw new IllegalArgumentException("No dispatcher registered for channel: " + channel);
        }
        if (!dispatcher.isEnabled()) {
            throw new IllegalStateException("Channel is disabled: " + channel);
        }
        return dispatcher;
    }
}
