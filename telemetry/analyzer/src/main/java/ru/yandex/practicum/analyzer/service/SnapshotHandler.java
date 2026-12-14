package ru.yandex.practicum.analyzer.service;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.ConditionType;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.List;
import java.util.Optional;
import java.util.function.ToIntFunction;

/**
 * Проверяет сценарии хаба по снапшоту и отправляет действия сработавших сценариев в Hub Router.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
public class SnapshotHandler {

    ScenarioRepository scenarioRepository;
    HubRouterClient hubRouterClient;

    public void handle(SensorsSnapshotAvro snapshot) {
        String hubId = snapshot.getHubId();
        List<Scenario> scenarios = scenarioRepository.findByHubId(hubId);

        scenarios.stream()
                .filter(scenario -> isTriggered(scenario, snapshot))
                .forEach(scenario -> {
                    log.info("Сценарий '{}' хаба {} сработал", scenario.getName(), hubId);
                    scenario.getActions().forEach(action ->
                            hubRouterClient.sendAction(hubId, scenario.getName(), action));
                });
    }

    /**
     * Сценарий срабатывает, когда выполнены все его условия.
     */
    private boolean isTriggered(Scenario scenario, SensorsSnapshotAvro snapshot) {
        return !scenario.getConditions().isEmpty()
                && scenario.getConditions().stream()
                .allMatch(sc -> isConditionMet(sc, snapshot));
    }

    private boolean isConditionMet(ScenarioCondition scenarioCondition, SensorsSnapshotAvro snapshot) {
        SensorStateAvro state = snapshot.getSensorsState().get(scenarioCondition.getId().getSensorId());
        if (state == null) {
            return false;
        }

        Condition condition = scenarioCondition.getCondition();
        if (condition.getValue() == null) {
            return false;
        }

        Optional<Integer> actual = extractValue(condition.getType(), state.getData());
        if (actual.isEmpty()) {
            return false;
        }

        int current = actual.get();
        int expected = condition.getValue();
        return switch (condition.getOperation()) {
            case EQUALS -> current == expected;
            case GREATER_THAN -> current > expected;
            case LOWER_THAN -> current < expected;
        };
    }

    /**
     * Достаёт из показаний датчика значение, соответствующее типу условия (boolean → 1/0).
     */
    private Optional<Integer> extractValue(ConditionType type, Object data) {
        return switch (type) {
            case MOTION -> read(data, MotionSensorAvro.class, m -> m.getMotion() ? 1 : 0);
            case LUMINOSITY -> read(data, LightSensorAvro.class, LightSensorAvro::getLuminosity);
            case SWITCH -> read(data, SwitchSensorAvro.class, s -> s.getState() ? 1 : 0);
            case TEMPERATURE -> read(data, ClimateSensorAvro.class, ClimateSensorAvro::getTemperatureC)
                    .or(() -> read(data, TemperatureSensorAvro.class, TemperatureSensorAvro::getTemperatureC));
            case CO2LEVEL -> read(data, ClimateSensorAvro.class, ClimateSensorAvro::getCo2Level);
            case HUMIDITY -> read(data, ClimateSensorAvro.class, ClimateSensorAvro::getHumidity);
        };
    }

    private static <T> Optional<Integer> read(Object data, Class<T> type, ToIntFunction<T> getter) {
        if (type.isInstance(data)) {
            return Optional.of(getter.applyAsInt(type.cast(data)));
        }
        return Optional.empty();
    }
}
