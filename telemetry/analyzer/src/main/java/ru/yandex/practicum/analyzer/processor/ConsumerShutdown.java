package ru.yandex.practicum.analyzer.processor;

import org.apache.kafka.clients.consumer.KafkaConsumer;

/**
 * Корректная остановка консьюмера при завершении JVM.
 */
final class ConsumerShutdown {

    private ConsumerShutdown() {
    }

    /**
     * Регистрирует хук: прерывает poll() через wakeup() и ждёт, пока поток-владелец
     * консьюмера закроет его (commit + close), чтобы JVM не завершилась раньше.
     */
    static void register(KafkaConsumer<?, ?> consumer, Thread consumerThread) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                consumerThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }
}
