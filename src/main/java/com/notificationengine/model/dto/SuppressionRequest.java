package com.notificationengine.model.dto;

import com.notificationengine.model.enums.NotificationChannel;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SuppressionRequest {

    @NotBlank(message = "userId is required")
    private String userId;

    @NotNull(message = "channel is required")
    private NotificationChannel channel;
}
