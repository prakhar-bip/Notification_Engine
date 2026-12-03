package com.notificationengine.kafka.consumer;

import com.notificationengine.model.dto.NotificationEvent;
import com.notificationengine.service.NotificationProcessor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumers for priority-tiered notification processing and DLQ logging.
 */
@Component
@ConditionalOnProperty(name = "notification.queue.mode", havingValue = "kafka", matchIfMissing = true)
@RequiredArgsConstructor
@Slf4j
public class NotificationConsumer {

    private final NotificationProcessor notificationProcessor;

    @KafkaListener(
            topics = "${notification.kafka.topics.high-priority}",
            containerFactory = "highPriorityContainerFactory"
    )
    public void consumeHighPriority(ConsumerRecord<String, NotificationEvent> record,
                                    Acknowledgment ack) {
        try {
            notificationProcessor.process(record.value(), "HIGH");
        } finally {
            ack.acknowledge();
        }
    }

    @KafkaListener(
            topics = "${notification.kafka.topics.low-priority}",
            containerFactory = "lowPriorityContainerFactory"
    )
    public void consumeLowPriority(ConsumerRecord<String, NotificationEvent> record,
                                   Acknowledgment ack) {
        try {
            notificationProcessor.process(record.value(), "LOW");
        } finally {
            ack.acknowledge();
        }
    }

    @KafkaListener(
            topics = "${notification.kafka.topics.dlq}",
            containerFactory = "dlqContainerFactory"
    )
    public void consumeDlq(ConsumerRecord<String, NotificationEvent> record,
                           Acknowledgment ack) {
        NotificationEvent event = record.value();
        log.warn("[DLQ] Received failed notification: id={}, channel={}, retries={}, recipient={}",
                event.getNotificationId(), event.getChannel(),
                event.getRetryCount(), event.getRecipient());
        ack.acknowledge();
    }
}
