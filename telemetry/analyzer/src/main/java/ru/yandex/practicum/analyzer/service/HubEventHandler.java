package ru.yandex.practicum.analyzer.service;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.*;

/**
 * Раскладывает событие хаба по типу payload и передаёт нужному сервису.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
public class HubEventHandler {

    DeviceService deviceService;
    ScenarioService scenarioService;

    public void handle(HubEventAvro event) {
        String hubId = event.getHubId();
        Object payload = event.getPayload();

        switch (payload) {
            case DeviceAddedEventAvro e -> deviceService.addDevice(hubId, e.getId());
            case DeviceRemovedEventAvro e -> deviceService.removeDevice(hubId, e.getId());
            case ScenarioAddedEventAvro e -> scenarioService.saveScenario(hubId, e);
            case ScenarioRemovedEventAvro e -> scenarioService.deleteScenario(hubId, e.getName());
            default -> log.warn("Неизвестный тип события хаба {}: {}", hubId, payload);
        }
    }
}
