package com.notificationengine.config;

import com.notificationengine.model.entity.DeliveryAuditLog;
import com.notificationengine.model.entity.Notification;
import com.notificationengine.model.entity.NotificationTemplate;
import com.notificationengine.model.entity.Suppression;
import com.notificationengine.model.enums.NotificationChannel;
import com.notificationengine.model.enums.NotificationStatus;
import com.notificationengine.model.enums.Priority;
import com.notificationengine.repository.DeliveryAuditLogRepository;
import com.notificationengine.repository.NotificationRepository;
import com.notificationengine.repository.NotificationTemplateRepository;
import com.notificationengine.repository.SuppressionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

/**
 * Idempotently seeds notification templates on startup so cloud/fresh databases
 * work without manual SQL script execution. Optionally seeds demo sample records
 * when notification.demo.seed-on-empty=true.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TemplateSeeder implements ApplicationRunner {

    private final NotificationTemplateRepository templateRepository;
    private final NotificationRepository notificationRepository;
    private final DeliveryAuditLogRepository auditLogRepository;
    private final SuppressionRepository suppressionRepository;

    @Value("${notification.demo.seed-on-empty:false}")
    private boolean seedDemoData;

    @Override
    @Transactional
    public void run(ApplicationArguments args) {
        seedTemplates();
        if (seedDemoData && notificationRepository.count() == 0) {
            seedSampleActivity();
        }
    }

    private void seedTemplates() {
        List<NotificationTemplate> defaults = List.of(
                NotificationTemplate.builder()
                        .templateCode("WELCOME_EMAIL")
                        .channel(NotificationChannel.EMAIL)
                        .subject("Welcome to {{appName}}, {{userName}}!")
                        .bodyTemplate("Hi {{userName}},\n\nWelcome to {{appName}}! We are excited to have you on board.\n\nYour account has been created successfully.\n\nBest regards,\nThe {{appName}} Team")
                        .build(),
                NotificationTemplate.builder()
                        .templateCode("OTP_SMS")
                        .channel(NotificationChannel.SMS)
                        .subject(null)
                        .bodyTemplate("Your OTP for {{appName}} is {{otpCode}}. Valid for {{validMinutes}} minutes. Do not share this with anyone.")
                        .build(),
                NotificationTemplate.builder()
                        .templateCode("ORDER_CONFIRMATION_EMAIL")
                        .channel(NotificationChannel.EMAIL)
                        .subject("Order #{{orderId}} Confirmed")
                        .bodyTemplate("Hi {{userName}},\n\nYour order #{{orderId}} has been confirmed.\n\nTotal: {{currency}}{{totalAmount}}\nEstimated Delivery: {{deliveryDate}}\n\nTrack your order: {{trackingUrl}}\n\nThank you for shopping with us!")
                        .build(),
                NotificationTemplate.builder()
                        .templateCode("PAYMENT_SUCCESS_PUSH")
                        .channel(NotificationChannel.PUSH)
                        .subject(null)
                        .bodyTemplate("Payment of {{currency}}{{amount}} received for {{description}}. Transaction ID: {{txnId}}")
                        .build(),
                NotificationTemplate.builder()
                        .templateCode("PASSWORD_RESET_EMAIL")
                        .channel(NotificationChannel.EMAIL)
                        .subject("Reset Your Password - {{appName}}")
                        .bodyTemplate("Hi {{userName}},\n\nWe received a request to reset your password.\n\nClick the link below to reset:\n{{resetLink}}\n\nThis link expires in {{expiryMinutes}} minutes.\n\nIf you did not request this, please ignore this email.")
                        .build(),
                NotificationTemplate.builder()
                        .templateCode("LOW_BALANCE_SMS")
                        .channel(NotificationChannel.SMS)
                        .subject(null)
                        .bodyTemplate("Alert: Your {{appName}} wallet balance is low ({{currency}}{{balance}}). Recharge now to avoid service interruption.")
                        .build(),
                NotificationTemplate.builder()
                        .templateCode("PROMO_PUSH")
                        .channel(NotificationChannel.PUSH)
                        .subject(null)
                        .bodyTemplate("{{promoTitle}}: {{promoDescription}}. Use code {{promoCode}} for {{discountPercent}}% off! Offer ends {{expiryDate}}.")
                        .build()
        );

        int inserted = 0;
        for (NotificationTemplate tpl : defaults) {
            if (!templateRepository.existsByTemplateCode(tpl.getTemplateCode())) {
                templateRepository.save(tpl);
                inserted++;
            }
        }
        if (inserted > 0) {
            log.info("Seeded {} default notification templates", inserted);
        }
    }

    private void seedSampleActivity() {
        LocalDateTime now = LocalDateTime.now();

        if (!suppressionRepository.existsByUserIdAndChannel("user-optout-demo", NotificationChannel.PUSH)) {
            suppressionRepository.save(Suppression.builder()
                    .userId("user-optout-demo")
                    .channel(NotificationChannel.PUSH)
                    .build());
        }

        Notification n1 = notificationRepository.save(Notification.builder()
                .idempotencyKey("demo-welcome-001")
                .userId("user-101")
                .channel(NotificationChannel.EMAIL)
                .priority(Priority.HIGH)
                .status(NotificationStatus.DELIVERED)
                .templateCode("WELCOME_EMAIL")
                .subject("Welcome to FinPay, Aarav!")
                .body("Hi Aarav, Welcome to FinPay! Your account has been created successfully.")
                .recipient("aarav@example.com")
                .dispatchedAt(now.minusMinutes(18))
                .deliveredAt(now.minusMinutes(18).plusSeconds(1))
                .build());
        saveAudit(n1.getId(), NotificationStatus.QUEUED, NotificationStatus.DISPATCHED, "Dispatching via EMAIL");
        saveAudit(n1.getId(), NotificationStatus.DISPATCHED, NotificationStatus.DELIVERED, "Successfully delivered via EMAIL");

        Notification n2 = notificationRepository.save(Notification.builder()
                .idempotencyKey("demo-otp-002")
                .userId("user-102")
                .channel(NotificationChannel.SMS)
                .priority(Priority.HIGH)
                .status(NotificationStatus.DELIVERED)
                .templateCode("OTP_SMS")
                .body("Your OTP for FinPay is 482913. Valid for 5 minutes.")
                .recipient("+919876543210")
                .dispatchedAt(now.minusMinutes(12))
                .deliveredAt(now.minusMinutes(12).plusSeconds(1))
                .build());
        saveAudit(n2.getId(), NotificationStatus.QUEUED, NotificationStatus.DISPATCHED, "Dispatching via SMS");
        saveAudit(n2.getId(), NotificationStatus.DISPATCHED, NotificationStatus.DELIVERED, "Successfully delivered via SMS");

        Notification n3 = notificationRepository.save(Notification.builder()
                .idempotencyKey("demo-promo-003")
                .userId("user-optout-demo")
                .channel(NotificationChannel.PUSH)
                .priority(Priority.LOW)
                .status(NotificationStatus.SUPPRESSED)
                .templateCode("PROMO_PUSH")
                .body("Summer Flash Sale: Get 50% off! Use code SUMMER50.")
                .recipient("device-token-optout-demo")
                .lastError("Delivery suppressed: User opted out of channel PUSH")
                .build());
        saveAudit(n3.getId(), NotificationStatus.QUEUED, NotificationStatus.SUPPRESSED,
                "Delivery suppressed: User opted out of channel PUSH");

        Notification n4 = notificationRepository.save(Notification.builder()
                .idempotencyKey("demo-dlq-004")
                .userId("user-104")
                .channel(NotificationChannel.EMAIL)
                .priority(Priority.LOW)
                .status(NotificationStatus.FAILED)
                .subject("Monthly Statement Ready")
                .body("Your monthly account statement is ready for download.")
                .recipient("dlq-test@example.com")
                .retryCount(3)
                .maxRetries(3)
                .lastError("Max retries exhausted: Email dispatch failed: SMTP connection timeout")
                .dispatchedAt(now.minusMinutes(5))
                .failedAt(now.minusMinutes(4))
                .build());
        saveAudit(n4.getId(), NotificationStatus.QUEUED, NotificationStatus.DISPATCHED, "Dispatching via EMAIL");
        saveAudit(n4.getId(), NotificationStatus.DISPATCHED, NotificationStatus.QUEUED, "Retry 1/3 scheduled in 1000ms | Error: Email dispatch failed: SMTP connection timeout");
        saveAudit(n4.getId(), NotificationStatus.QUEUED, NotificationStatus.DISPATCHED, "Dispatching via EMAIL (retry #1)");
        saveAudit(n4.getId(), NotificationStatus.DISPATCHED, NotificationStatus.FAILED, "Max retries exhausted: Email dispatch failed: SMTP connection timeout");

        log.info("Seeded sample demo notifications for live dashboard preview");
    }

    private void saveAudit(Long notificationId, NotificationStatus prev, NotificationStatus next, String msg) {
        auditLogRepository.save(DeliveryAuditLog.builder()
                .notificationId(notificationId)
                .previousStatus(prev)
                .newStatus(next)
                .message(msg)
                .build());
    }
}
