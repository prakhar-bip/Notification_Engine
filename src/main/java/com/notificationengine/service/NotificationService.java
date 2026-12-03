package com.notificationengine.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.notificationengine.model.dto.*;
import com.notificationengine.model.entity.Notification;
import com.notificationengine.model.entity.NotificationTemplate;
import com.notificationengine.model.enums.NotificationStatus;
import com.notificationengine.model.enums.Priority;
import com.notificationengine.queue.NotificationEventBus;
import com.notificationengine.repository.NotificationRepository;
import com.notificationengine.repository.NotificationTemplateRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Main notification ingestion and query service.
 * Orchestrates: validation -> template rendering -> DB persist (committed) -> async event publish.
 */
@Service
@Slf4j
public class NotificationService {

    private final NotificationRepository notificationRepository;
    private final NotificationTemplateRepository templateRepository;
    private final NotificationEventBus eventBus;
    private final TemplateEngine templateEngine;
    private final DeliveryStatusService deliveryStatusService;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;
    private final Counter receivedCounter;
    private final Counter batchCounter;
    private final int defaultMaxRetries;

    public NotificationService(
            NotificationRepository notificationRepository,
            NotificationTemplateRepository templateRepository,
            NotificationEventBus eventBus,
            TemplateEngine templateEngine,
            DeliveryStatusService deliveryStatusService,
            ObjectMapper objectMapper,
            TransactionTemplate transactionTemplate,
            MeterRegistry meterRegistry,
            @Value("${notification.retry.max-attempts:5}") int defaultMaxRetries) {
        this.notificationRepository = notificationRepository;
        this.templateRepository = templateRepository;
        this.eventBus = eventBus;
        this.templateEngine = templateEngine;
        this.deliveryStatusService = deliveryStatusService;
        this.objectMapper = objectMapper;
        this.transactionTemplate = transactionTemplate;
        this.defaultMaxRetries = defaultMaxRetries;
        this.receivedCounter = Counter.builder("notification.received").register(meterRegistry);
        this.batchCounter = Counter.builder("notification.batch.received").register(meterRegistry);
    }

    /**
     * Accept a single notification request.
     * Commits DB insert BEFORE publishing to the event bus to avoid consumer race conditions.
     */
    public NotificationResponse sendNotification(NotificationRequest request) {
        receivedCounter.increment();

        Optional<Notification> existing = notificationRepository.findByIdempotencyKey(request.getIdempotencyKey());
        if (existing.isPresent()) {
            log.info("Duplicate notification request, returning existing: {}", existing.get().getId());
            return DeliveryStatusService.toResponse(existing.get());
        }

        String subject = request.getSubject();
        String body = request.getBody();

        if (request.getTemplateCode() != null && !request.getTemplateCode().isBlank()) {
            TemplateEngine.RenderedTemplate rendered = templateEngine.render(
                    request.getTemplateCode(),
                    request.getTemplateParams() != null ? request.getTemplateParams() : Map.of()
            );
            subject = rendered.subject();
            body = rendered.body();
        }

        if (body == null || body.isBlank()) {
            throw new IllegalArgumentException("Notification body is required (provide body or valid templateCode)");
        }

        final String finalSubject = subject;
        final String finalBody = body;
        boolean simulateFailure = request.getMetadata() != null
                && "true".equalsIgnoreCase(request.getMetadata().get("simulateFail"));

        Notification saved;
        try {
            saved = transactionTemplate.execute(status -> {
                Notification notification = Notification.builder()
                        .idempotencyKey(request.getIdempotencyKey())
                        .userId(request.getUserId())
                        .channel(request.getChannel())
                        .priority(request.getPriority() != null ? request.getPriority() : Priority.LOW)
                        .status(NotificationStatus.QUEUED)
                        .templateCode(request.getTemplateCode())
                        .subject(finalSubject)
                        .body(finalBody)
                        .recipient(request.getRecipient())
                        .metadata(serializeMetadata(request.getMetadata()))
                        .maxRetries(defaultMaxRetries)
                        .build();
                return notificationRepository.save(notification);
            });
        } catch (DataIntegrityViolationException e) {
            Notification raceExisting = notificationRepository.findByIdempotencyKey(request.getIdempotencyKey())
                    .orElseThrow(() -> e);
            log.info("Concurrent duplicate notification resolved idempotently: {}", raceExisting.getId());
            return DeliveryStatusService.toResponse(raceExisting);
        }

        if (saved == null) {
            throw new IllegalStateException("Failed to persist notification");
        }

        log.info("Notification persisted: id={}, channel={}, priority={}, recipient={}",
                saved.getId(), saved.getChannel(), saved.getPriority(), saved.getRecipient());

        NotificationEvent event = NotificationEvent.from(saved, simulateFailure);
        eventBus.publish(event);

        return DeliveryStatusService.toResponse(saved);
    }

    /**
     * Batch send notifications (up to 1000 per batch).
     */
    public List<NotificationResponse> sendBatch(BatchNotificationRequest batchRequest) {
        batchCounter.increment();
        log.info("Processing batch of {} notifications", batchRequest.getNotifications().size());

        List<NotificationResponse> responses = new ArrayList<>();
        for (NotificationRequest request : batchRequest.getNotifications()) {
            responses.add(sendNotification(request));
        }
        return responses;
    }

    public NotificationResponse getNotificationStatus(Long id) {
        return deliveryStatusService.getStatus(id);
    }

    public NotificationResponse getNotificationByKey(String idempotencyKey) {
        return deliveryStatusService.getStatusByIdempotencyKey(idempotencyKey);
    }

    public Page<NotificationResponse> getNotificationsByUser(String userId, Pageable pageable) {
        return notificationRepository.findByUserId(userId, pageable)
                .map(DeliveryStatusService::toResponse);
    }

    public List<NotificationResponse> getRecentNotifications(int limit) {
        int clampedLimit = Math.max(1, Math.min(limit, 50));
        return notificationRepository.findAllByOrderByIdDesc(PageRequest.of(0, clampedLimit))
                .getContent()
                .stream()
                .map(DeliveryStatusService::toResponse)
                .toList();
    }

    public List<NotificationTemplate> getActiveTemplates() {
        return templateRepository.findAll().stream()
                .filter(t -> Boolean.TRUE.equals(t.getIsActive()))
                .toList();
    }

    public Map<String, Object> getStats() {
        List<Object[]> statusCounts = notificationRepository.countByStatusGrouped();
        List<Object[]> channelCounts = notificationRepository.countByChannelAndStatusGrouped();

        return Map.of(
                "byStatus", statusCounts.stream()
                        .collect(Collectors.toMap(
                                row -> ((NotificationStatus) row[0]).name(),
                                row -> row[1])),
                "byChannelAndStatus", channelCounts.stream()
                        .map(row -> Map.of(
                                "channel", row[0].toString(),
                                "status", row[1].toString(),
                                "count", row[2]))
                        .toList(),
                "last24h", notificationRepository.countCreatedSince(
                        LocalDateTime.now().minusHours(24))
        );
    }

    private String serializeMetadata(Map<String, String> metadata) {
        if (metadata == null || metadata.isEmpty()) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(metadata);
        } catch (JsonProcessingException e) {
            log.warn("Failed to serialize metadata", e);
            return null;
        }
    }
}
