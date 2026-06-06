package com.notificationengine.controller;

import com.notificationengine.model.dto.SuppressionRequest;
import com.notificationengine.model.entity.Suppression;
import com.notificationengine.model.enums.NotificationChannel;
import com.notificationengine.service.SuppressionService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/suppressions")
@RequiredArgsConstructor
@Slf4j
public class SuppressionController {

    private final SuppressionService suppressionService;

    /**
     * Get all active opt-outs.
     * GET /api/v1/suppressions
     */
    @GetMapping
    public ResponseEntity<List<Suppression>> getAll() {
        log.info("GET /api/v1/suppressions | Listing all opt-outs");
        return ResponseEntity.ok(suppressionService.getAll());
    }

    /**
     * Opt-out a user from a channel.
     * POST /api/v1/suppressions
     */
    @PostMapping
    public ResponseEntity<Map<String, String>> suppress(@Valid @RequestBody SuppressionRequest request) {
        log.info("Opt-out request received: user={}, channel={}", request.getUserId(), request.getChannel());
        suppressionService.suppress(request.getUserId(), request.getChannel());
        return ResponseEntity.ok(Map.of(
                "message", "User successfully opted out from " + request.getChannel(),
                "userId", request.getUserId(),
                "channel", request.getChannel().name()
        ));
    }

    /**
     * Opt-in (allow) a user back to a channel.
     * DELETE /api/v1/suppressions
     */
    @DeleteMapping
    public ResponseEntity<Map<String, String>> allow(
            @RequestParam String userId,
            @RequestParam NotificationChannel channel) {
        log.info("Opt-in request received: user={}, channel={}", userId, channel);
        suppressionService.allow(userId, channel);
        return ResponseEntity.ok(Map.of(
                "message", "User successfully opted back into " + channel,
                "userId", userId,
                "channel", channel.name()
        ));
    }
}
