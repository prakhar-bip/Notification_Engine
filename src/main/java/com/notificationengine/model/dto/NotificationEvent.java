package com.notificationengine.model.dto;

import com.notificationengine.model.entity.Notification;
import com.notificationengine.model.enums.NotificationChannel;
import com.notificationengine.model.enums.Priority;
import lombok.*;

import java.io.Serializable;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationEvent implements Serializable {
    private Long notificationId;
    private String idempotencyKey;
    private String userId;
    private NotificationChannel channel;
    private Priority priority;
    private String subject;
    private String body;
    private String recipient;
    private Integer retryCount;
    private Integer maxRetries;
    private Boolean simulateFailure;
    private LocalDateTime createdAt;

    public static NotificationEvent from(Notification n) {
        return from(n, false);
    }

    public static NotificationEvent from(Notification n, boolean simulateFailure) {
        return NotificationEvent.builder()
                .notificationId(n.getId())
                .idempotencyKey(n.getIdempotencyKey())
                .userId(n.getUserId())
                .channel(n.getChannel())
                .priority(n.getPriority())
                .subject(n.getSubject())
                .body(n.getBody())
                .recipient(n.getRecipient())
                .retryCount(n.getRetryCount())
                .maxRetries(n.getMaxRetries())
                .simulateFailure(simulateFailure)
                .createdAt(n.getCreatedAt())
                .build();
    }
}
