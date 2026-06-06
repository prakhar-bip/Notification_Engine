package com.notificationengine.config;

import com.notificationengine.model.dto.NotificationEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${notification.kafka.consumer.high-priority-concurrency}")
    private int highPriorityConcurrency;

    @Value("${notification.kafka.consumer.low-priority-concurrency}")
    private int lowPriorityConcurrency;

    // ─── Producer ───────────────────────────────────────────

    @Bean
    public ProducerFactory<String, NotificationEvent> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, NotificationEvent> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    // ─── Consumer base config ───────────────────────────────

    private Map<String, Object> baseConsumerProps(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.notificationengine.*");
        props.put(JsonDeserializer.TYPE_MAPPINGS,
                "notificationEvent:com.notificationengine.model.dto.NotificationEvent");
        return props;
    }

    private ConsumerFactory<String, NotificationEvent> consumerFactory(String groupId) {
        return new DefaultKafkaConsumerFactory<>(baseConsumerProps(groupId));
    }

    // ─── High-priority consumer: 6 concurrent threads ──────

    /**
     * SDE DESIGN CHOICE (High Concurrency Consumer Factory):
     * - Configured with a higher concurrency level (6 threads) to process urgent notification requests (like OTPs) quickly.
     * - Concurrency matches the 6 partitions of the high-priority Kafka topic, allowing full parallel processing (1 thread per partition).
     * - Uses MANUAL_IMMEDIATE acknowledgment so we only commit offsets after processing is successfully complete.
     * - Employs a custom error handler with 0 retries at the Kafka level; this is because we manage retries
     *   manually in our service layer with custom business rules (exponential backoff / DB tracking / DLQ).
     */
    @Bean("highPriorityContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> highPriorityContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory("ne-high-priority-group"));
        factory.setConcurrency(highPriorityConcurrency);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        return factory;
    }

    // ─── Low-priority consumer: 3 concurrent threads ────────

    /**
     * SDE DESIGN CHOICE (Low Concurrency Consumer Factory):
     * - Configured with a lower concurrency level (3 threads) matching the 3 partitions of the low-priority topic.
     * - Saves resource costs by allocating fewer active threads to marketing/promotional notification pipelines.
     */
    @Bean("lowPriorityContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> lowPriorityContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory("ne-low-priority-group"));
        factory.setConcurrency(lowPriorityConcurrency);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        return factory;
    }

    // ─── DLQ consumer: single thread ────────────────────────

    /**
     * SDE DESIGN CHOICE (Dead Letter Queue Consumer Factory):
     * - A single concurrency thread is used because messages in DLQ are only read occasionally,
     *   logged, and held for manual inspection/reprocessing. High throughput is not needed.
     */
    @Bean("dlqContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> dlqContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory("ne-dlq-group"));
        factory.setConcurrency(1);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        return factory;
    }
}
