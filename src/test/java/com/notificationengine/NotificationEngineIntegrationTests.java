package com.notificationengine;

import com.notificationengine.model.dto.NotificationRequest;
import com.notificationengine.model.dto.NotificationResponse;
import com.notificationengine.model.dto.SuppressionRequest;
import com.notificationengine.model.enums.NotificationChannel;
import com.notificationengine.model.enums.NotificationStatus;
import com.notificationengine.model.enums.Priority;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("demo")
@TestPropertySource(properties = {
        "notification.simulation.random-failure-enabled=false",
        "notification.retry.initial-interval-ms=100",
        "notification.retry.max-attempts=2",
        "notification.retry.poll-interval-ms=200"
})
class NotificationEngineIntegrationTests {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void healthAndTemplatesAreReadyOnStartup() {
        ResponseEntity<Map> health = restTemplate.getForEntity("/api/v1/admin/health", Map.class);
        assertEquals(HttpStatus.OK, health.getStatusCode());
        assertEquals("UP", health.getBody().get("status"));
        assertEquals("in-memory", health.getBody().get("queueMode"));

        ResponseEntity<List> templates = restTemplate.getForEntity("/api/v1/notifications/templates", List.class);
        assertEquals(HttpStatus.OK, templates.getStatusCode());
        assertTrue(templates.getBody().size() >= 7);
    }

    @Test
    void templateDeliveryAndIdempotencyEndToEnd() throws Exception {
        NotificationRequest req = NotificationRequest.builder()
                .idempotencyKey("int-idemp-001")
                .userId("int-user-1")
                .channel(NotificationChannel.EMAIL)
                .priority(Priority.HIGH)
                .templateCode("WELCOME_EMAIL")
                .templateParams(Map.of("userName", "Prakhar", "appName", "NE"))
                .recipient("prakhar@example.com")
                .build();

        ResponseEntity<NotificationResponse> first = restTemplate.postForEntity(
                "/api/v1/notifications", req, NotificationResponse.class);
        assertEquals(HttpStatus.ACCEPTED, first.getStatusCode());
        assertNotNull(first.getBody().getId());

        ResponseEntity<NotificationResponse> duplicate = restTemplate.postForEntity(
                "/api/v1/notifications", req, NotificationResponse.class);
        assertEquals(HttpStatus.ACCEPTED, duplicate.getStatusCode());
        assertEquals(first.getBody().getId(), duplicate.getBody().getId());

        NotificationResponse finalState = awaitStatus(first.getBody().getId(), NotificationStatus.DELIVERED, 5000);
        assertEquals(NotificationStatus.DELIVERED, finalState.getStatus());

        ResponseEntity<List> audit = restTemplate.getForEntity(
                "/api/v1/admin/audit/" + first.getBody().getId(), List.class);
        assertEquals(HttpStatus.OK, audit.getStatusCode());
        assertTrue(audit.getBody().size() >= 2);
    }

    @Test
    void suppressionBlocksDelivery() throws Exception {
        SuppressionRequest sup = SuppressionRequest.builder()
                .userId("suppressed-int-user")
                .channel(NotificationChannel.PUSH)
                .build();
        ResponseEntity<Map> supRes = restTemplate.postForEntity("/api/v1/suppressions", sup, Map.class);
        assertEquals(HttpStatus.OK, supRes.getStatusCode());

        NotificationRequest req = NotificationRequest.builder()
                .idempotencyKey("int-suppress-001")
                .userId("suppressed-int-user")
                .channel(NotificationChannel.PUSH)
                .priority(Priority.LOW)
                .body("Blocked promo")
                .recipient("device-abc")
                .build();
        ResponseEntity<NotificationResponse> created = restTemplate.postForEntity(
                "/api/v1/notifications", req, NotificationResponse.class);
        assertEquals(HttpStatus.ACCEPTED, created.getStatusCode());

        NotificationResponse finalState = awaitStatus(created.getBody().getId(), NotificationStatus.SUPPRESSED, 5000);
        assertEquals(NotificationStatus.SUPPRESSED, finalState.getStatus());
    }

    @Test
    void slidingWindowRateLimiterThrottlesSmsBurst() throws Exception {
        String userId = "burst-int-user";
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            NotificationRequest req = NotificationRequest.builder()
                    .idempotencyKey("int-burst-" + i)
                    .userId(userId)
                    .channel(NotificationChannel.SMS)
                    .priority(Priority.HIGH)
                    .body("OTP " + i)
                    .recipient("+919999988888")
                    .build();
            ResponseEntity<NotificationResponse> res = restTemplate.postForEntity(
                    "/api/v1/notifications", req, NotificationResponse.class);
            assertEquals(HttpStatus.ACCEPTED, res.getStatusCode());
            ids.add(res.getBody().getId());
        }

        Thread.sleep(1500);
        long limited = 0;
        long delivered = 0;
        for (Long id : ids) {
            NotificationResponse state = restTemplate.getForObject("/api/v1/notifications/" + id, NotificationResponse.class);
            if (state.getStatus() == NotificationStatus.RATE_LIMITED) limited++;
            if (state.getStatus() == NotificationStatus.DELIVERED) delivered++;
        }
        assertEquals(2, delivered);
        assertEquals(2, limited);
    }

    @Test
    void retryRecoversTransientFailuresAndDlqReprocessesPermanentFailures() throws Exception {
        // 1. Auto-retry self-healing (retry-test@ fails attempts 0 & 1, succeeds on attempt 2)
        NotificationRequest retryReq = NotificationRequest.builder()
                .idempotencyKey("int-retry-001")
                .userId("retry-int-user")
                .channel(NotificationChannel.EMAIL)
                .priority(Priority.HIGH)
                .body("Retry test")
                .recipient("retry-test@example.com")
                .build();
        NotificationResponse retryCreated = restTemplate.postForEntity(
                "/api/v1/notifications", retryReq, NotificationResponse.class).getBody();

        NotificationResponse recovered = awaitStatus(retryCreated.getId(), NotificationStatus.DELIVERED, 6000);
        assertEquals(NotificationStatus.DELIVERED, recovered.getStatus());
        assertEquals(2, recovered.getRetryCount());

        // 2. Permanent failure -> DLQ -> manual reprocess with corrected recipient
        NotificationRequest dlqReq = NotificationRequest.builder()
                .idempotencyKey("int-dlq-001")
                .userId("dlq-int-user")
                .channel(NotificationChannel.EMAIL)
                .priority(Priority.LOW)
                .body("DLQ test")
                .recipient("dlq-test@example.com")
                .build();
        NotificationResponse dlqCreated = restTemplate.postForEntity(
                "/api/v1/notifications", dlqReq, NotificationResponse.class).getBody();

        NotificationResponse failed = awaitStatus(dlqCreated.getId(), NotificationStatus.FAILED, 6000);
        assertEquals(NotificationStatus.FAILED, failed.getStatus());

        ResponseEntity<NotificationResponse> reprocessed = restTemplate.postForEntity(
                "/api/v1/admin/notifications/" + dlqCreated.getId() + "/reprocess?recipient=fixed@example.com",
                null, NotificationResponse.class);
        assertEquals(HttpStatus.ACCEPTED, reprocessed.getStatusCode());

        NotificationResponse finalDelivered = awaitStatus(dlqCreated.getId(), NotificationStatus.DELIVERED, 5000);
        assertEquals(NotificationStatus.DELIVERED, finalDelivered.getStatus());
        assertEquals("fixed@example.com", finalDelivered.getRecipient());
    }

    private NotificationResponse awaitStatus(Long id, NotificationStatus expected, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        NotificationResponse last = null;
        while (System.currentTimeMillis() < deadline) {
            last = restTemplate.getForObject("/api/v1/notifications/" + id, NotificationResponse.class);
            if (last != null && last.getStatus() == expected) {
                return last;
            }
            Thread.sleep(150);
        }
        fail("Timed out waiting for notification " + id + " to reach " + expected + ", last state=" + last);
        return last;
    }
}
