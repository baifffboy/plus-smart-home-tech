package ru.yandex.practicum.analyzer.processor;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.analyzer.service.SnapshotHandler;
import ru.yandex.practicum.kafka.common.config.KafkaTopics;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Цикл опроса топика telemetry.snapshots.v1.
 * Повторная обработка снапшотов нежелательна (повторно уйдут команды устройствам),
 * поэтому смещение фиксируется после каждого сообщения.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
public class SnapshotProcessor {

    KafkaConsumer<String, SensorsSnapshotAvro> consumer;
    AnalyzerKafkaProperties properties;
    SnapshotHandler handler;

    public void start() {
        ConsumerShutdown.register(consumer, Thread.currentThread());
        Duration pollTimeout = Duration.ofMillis(properties.getSnapshotConsumer().getPollTimeoutMs());

        try {
            consumer.subscribe(List.of(KafkaTopics.SNAPSHOTS_TOPIC));
            log.info("SnapshotProcessor подписан на топик {}", KafkaTopics.SNAPSHOTS_TOPIC);

            while (true) {
                ConsumerRecords<String, SensorsSnapshotAvro> records = consumer.poll(pollTimeout);

                for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {
                    try {
                        handler.handle(record.value());
                    } catch (Exception e) {
                        log.error("Ошибка обработки снапшота: offset={}", record.offset(), e);
                    }

                    consumer.commitSync(Map.of(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)));
                }
            }
        } catch (WakeupException ignored) {
            log.info("SnapshotProcessor: получен сигнал остановки");
        } catch (Exception e) {
            log.error("SnapshotProcessor остановлен из-за ошибки", e);
        } finally {
            consumer.close();
            log.info("Консьюмер снапшотов закрыт");
        }
    }
}
