package ru.yandex.practicum.analyzer.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.yandex.practicum.kafka.common.serialization.HubEventDeserializer;
import ru.yandex.practicum.kafka.common.serialization.SensorsSnapshotDeserializer;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.Properties;

@Configuration
public class KafkaConfig {

    // destroyMethod = "" — консьюмеры закрывают сами процессоры в своих потоках.
    // KafkaConsumer не потокобезопасен, поэтому Spring не должен вызывать close() из другого потока.

    @Bean(destroyMethod = "")
    public KafkaConsumer<String, HubEventAvro> hubEventConsumer(AnalyzerKafkaProperties properties) {
        return new KafkaConsumer<>(consumerProperties(
                properties.getBootstrapServers(),
                properties.getHubConsumer(),
                HubEventDeserializer.class));
    }

    @Bean(destroyMethod = "")
    public KafkaConsumer<String, SensorsSnapshotAvro> snapshotConsumer(AnalyzerKafkaProperties properties) {
        return new KafkaConsumer<>(consumerProperties(
                properties.getBootstrapServers(),
                properties.getSnapshotConsumer(),
                SensorsSnapshotDeserializer.class));
    }

    private Properties consumerProperties(String bootstrapServers,
                                          AnalyzerKafkaProperties.ConsumerProperties consumer,
                                          Class<?> valueDeserializer) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, consumer.getGroupId());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, consumer.getClientId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, consumer.getAutoOffsetReset());
        // смещения фиксируем вручную после обработки
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        if (consumer.getMaxPollRecords() != null) {
            props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumer.getMaxPollRecords());
        }
        return props;
    }
}
