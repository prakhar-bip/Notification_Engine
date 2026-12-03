package com.notificationengine.model.enums;

import java.util.Set;
import java.util.Map;

/**
 * Delivery status state machine:
 *
 *   QUEUED ──→ DISPATCHED ──→ DELIVERED
 *     │            │
 *     └────────────└──→ FAILED
 *
 * Valid transitions are enforced at the service layer.
 */
public enum NotificationStatus {
    QUEUED,
    DISPATCHED,
    DELIVERED,
    FAILED,
    SUPPRESSED,   // User opted out of this channel
    RATE_LIMITED; // Exceeded message limit per time window

    private static final Map<NotificationStatus, Set<NotificationStatus>> VALID_TRANSITIONS = Map.of(
            QUEUED,      Set.of(DISPATCHED, FAILED, SUPPRESSED, RATE_LIMITED),
            DISPATCHED,  Set.of(DELIVERED, FAILED, QUEUED, SUPPRESSED, RATE_LIMITED),
            DELIVERED,   Set.of(),           // terminal
            FAILED,      Set.of(QUEUED),     // allow re-queue from DLQ
            SUPPRESSED,  Set.of(),           // terminal
            RATE_LIMITED,Set.of()            // terminal
    );

    public boolean canTransitionTo(NotificationStatus target) {
        return VALID_TRANSITIONS.getOrDefault(this, Set.of()).contains(target);
    }
}
