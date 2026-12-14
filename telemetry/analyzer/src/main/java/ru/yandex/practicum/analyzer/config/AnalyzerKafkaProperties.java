package ru.yandex.practicum.analyzer.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Внешняя конфигурация Kafka-консьюмеров (префикс analyzer.kafka в application.yml).
 */
@Getter
@Setter
@ConfigurationProperties(prefix = "analyzer.kafka")
public class AnalyzerKafkaProperties {

    private String bootstrapServers = "localhost:9092";
    private String hubsTopic = "telemetry.hubs.v1";
    private String snapshotsTopic = "telemetry.snapshots.v1";
    private ConsumerProperties hubConsumer = new ConsumerProperties();
    private ConsumerProperties snapshotConsumer = new ConsumerProperties();

    @Getter
    @Setter
    public static class ConsumerProperties {
        private String groupId;
        private String clientId;
        private String autoOffsetReset = "earliest";
        private int pollTimeoutMs = 1000;
        private Integer maxPollRecords;
    }
}