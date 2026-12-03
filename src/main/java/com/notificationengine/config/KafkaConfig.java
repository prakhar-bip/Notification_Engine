package com.notificationengine.config;

import com.notificationengine.model.dto.NotificationEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
@ConditionalOnProperty(name = "notification.queue.mode", havingValue = "kafka", matchIfMissing = true)
public class KafkaConfig {

    private final KafkaProperties kafkaProperties;
    private final ObjectProvider<SslBundles> sslBundlesProvider;

    @Value("${notification.kafka.topics.high-priority}")
    private String highPriorityTopic;

    @Value("${notification.kafka.topics.low-priority}")
    private String lowPriorityTopic;

    @Value("${notification.kafka.topics.dlq}")
    private String dlqTopic;

    @Value("${notification.kafka.topic-partitions.high:6}")
    private int highPriorityPartitions;

    @Value("${notification.kafka.topic-partitions.low:3}")
    private int lowPriorityPartitions;

    @Value("${notification.kafka.topic-partitions.dlq:2}")
    private int dlqPartitions;

    @Value("${notification.kafka.consumer.high-priority-concurrency:6}")
    private int highPriorityConcurrency;

    @Value("${notification.kafka.consumer.low-priority-concurrency:3}")
    private int lowPriorityConcurrency;

    @Value("${notification.kafka.compression-type:gzip}")
    private String compressionType;

    public KafkaConfig(KafkaProperties kafkaProperties, ObjectProvider<SslBundles> sslBundlesProvider) {
        this.kafkaProperties = kafkaProperties;
        this.sslBundlesProvider = sslBundlesProvider;
    }

    // ─── Producer ───────────────────────────────────────────

    @Bean
    public ProducerFactory<String, NotificationEvent> producerFactory() {
        Map<String, Object> props = new HashMap<>(
                kafkaProperties.buildProducerProperties(sslBundlesProvider.getIfAvailable()));
        normalizePemSslProps(props);

        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, NotificationEvent> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    // ─── Admin & Auto-Topic Declaration ─────────────────────

    @Bean
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> props = new HashMap<>(
                kafkaProperties.buildAdminProperties(sslBundlesProvider.getIfAvailable()));
        normalizePemSslProps(props);
        KafkaAdmin admin = new KafkaAdmin(props);
        admin.setFatalIfBrokerNotAvailable(false);
        return admin;
    }

    @Bean
    @ConditionalOnProperty(name = "notification.kafka.auto-create-topics", havingValue = "true", matchIfMissing = true)
    public NewTopic highPriorityTopic() {
        return TopicBuilder.name(highPriorityTopic)
                .partitions(highPriorityPartitions)
                .replicas(1)
                .build();
    }

    @Bean
    @ConditionalOnProperty(name = "notification.kafka.auto-create-topics", havingValue = "true", matchIfMissing = true)
    public NewTopic lowPriorityTopic() {
        return TopicBuilder.name(lowPriorityTopic)
                .partitions(lowPriorityPartitions)
                .replicas(1)
                .build();
    }

    @Bean
    @ConditionalOnProperty(name = "notification.kafka.auto-create-topics", havingValue = "true", matchIfMissing = true)
    public NewTopic dlqTopic() {
        return TopicBuilder.name(dlqTopic)
                .partitions(dlqPartitions)
                .replicas(1)
                .build();
    }

    // ─── Consumer base config ───────────────────────────────

    private Map<String, Object> baseConsumerProps(String groupId) {
        Map<String, Object> props = new HashMap<>(
                kafkaProperties.buildConsumerProperties(sslBundlesProvider.getIfAvailable()));
        normalizePemSslProps(props);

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

    /**
     * Normalize escaped newlines ("\n") in inline PEM certificates/keys supplied
     * via PaaS environment variables (Render, Koyeb, Railway).
     */
    private void normalizePemSslProps(Map<String, Object> props) {
        normalizePemKey(props, "ssl.truststore.certificates");
        normalizePemKey(props, "ssl.keystore.certificate.chain");
        normalizePemKey(props, "ssl.keystore.key");
    }

    private void normalizePemKey(Map<String, Object> props, String key) {
        Object val = props.get(key);
        if (val instanceof String s && s.contains("\\n")) {
            props.put(key, s.replace("\\n", "\n"));
        }
    }

    // ─── High-priority consumer ─────────────────────────────

    @Bean("highPriorityContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> highPriorityContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory("ne-high-priority-group"));
        factory.setConcurrency(highPriorityConcurrency);
        factory.setMissingTopicsFatal(false);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        return factory;
    }

    // ─── Low-priority consumer ──────────────────────────────

    @Bean("lowPriorityContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> lowPriorityContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory("ne-low-priority-group"));
        factory.setConcurrency(lowPriorityConcurrency);
        factory.setMissingTopicsFatal(false);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        return factory;
    }

    // ─── DLQ consumer ───────────────────────────────────────

    @Bean("dlqContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> dlqContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory("ne-dlq-group"));
        factory.setConcurrency(1);
        factory.setMissingTopicsFatal(false);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        return factory;
    }
}
