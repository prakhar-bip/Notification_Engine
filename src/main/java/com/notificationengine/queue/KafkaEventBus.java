package com.notificationengine.queue;

import com.notificationengine.kafka.producer.NotificationProducer;
import com.notificationengine.model.dto.NotificationEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Apache Kafka implementation of NotificationEventBus.
 */
@Component
@ConditionalOnProperty(name = "notification.queue.mode", havingValue = "kafka", matchIfMissing = true)
@Slf4j
public class KafkaEventBus implements NotificationEventBus {

    private final NotificationProducer notificationProducer;
    private final KafkaTemplate<String, NotificationEvent> kafkaTemplate;
    private final String dlqTopic;
    private final Counter dlqCounter;

    public KafkaEventBus(
            NotificationProducer notificationProducer,
            KafkaTemplate<String, NotificationEvent> kafkaTemplate,
            @Value("${notification.kafka.topics.dlq}") String dlqTopic,
            MeterRegistry meterRegistry) {
        this.notificationProducer = notificationProducer;
        this.kafkaTemplate = kafkaTemplate;
        this.dlqTopic = dlqTopic;
        this.dlqCounter = Counter.builder("notification.dlq.count").register(meterRegistry);
    }

    @Override
    public void publish(NotificationEvent event) {
        notificationProducer.publish(event);
    }

    @Override
    public void publishToDlq(NotificationEvent event) {
        kafkaTemplate.send(dlqTopic, event.getIdempotencyKey(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish notification {} to DLQ topic '{}'",
                                event.getNotificationId(), dlqTopic, ex);
                    } else {
                        log.warn("Published notification {} to DLQ topic '{}'",
                                event.getNotificationId(), dlqTopic);
                    }
                });
        dlqCounter.increment();
    }

    @Override
    public String getMode() {
        return "kafka";
    }
}
