package ru.yandex.practicum.analyzer.processor;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.analyzer.service.HubEventHandler;
import ru.yandex.practicum.kafka.common.config.KafkaTopics;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import java.time.Duration;
import java.util.List;

/**
 * Цикл опроса топика telemetry.hubs.v1: добавление/удаление устройств и сценариев.
 * Поток сообщений небольшой, а повторная обработка безопасна (операции идемпотентны),
 * поэтому смещения фиксируем один раз после каждой пачки.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
public class HubEventProcessor implements Runnable {

    KafkaConsumer<String, HubEventAvro> consumer;
    AnalyzerKafkaProperties properties;
    HubEventHandler handler;

    @Override
    public void run() {
        ConsumerShutdown.register(consumer, Thread.currentThread());
        Duration pollTimeout = Duration.ofMillis(properties.getHubConsumer().getPollTimeoutMs());

        try {
            consumer.subscribe(List.of(KafkaTopics.HUBS_TOPIC));
            log.info("HubEventProcessor подписан на топик {}", KafkaTopics.HUBS_TOPIC);

            while (true) {
                ConsumerRecords<String, HubEventAvro> records = consumer.poll(pollTimeout);

                for (ConsumerRecord<String, HubEventAvro> record : records) {
                    try {
                        handler.handle(record.value());
                    } catch (Exception e) {
                        log.error("Ошибка обработки события хаба: offset={}", record.offset(), e);
                    }
                }

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (WakeupException ignored) {
            log.info("HubEventProcessor: получен сигнал остановки");
        } catch (Exception e) {
            log.error("HubEventProcessor остановлен из-за ошибки", e);
        } finally {
            try {
                consumer.commitSync();
            } catch (Exception e) {
                log.warn("Не удалось зафиксировать смещения при остановке HubEventProcessor", e);
            } finally {
                consumer.close();
                log.info("Консьюмер событий хабов закрыт");
            }
        }
    }
}
