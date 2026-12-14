package ru.yandex.practicum.analyzer.service;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.*;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
public class ScenarioService {

    ScenarioRepository scenarioRepository;
    SensorRepository sensorRepository;
    ConditionRepository conditionRepository;
    ActionRepository actionRepository;

    /**
     * Добавляет сценарий. Если сценарий с таким именем в хабе уже есть — заменяет его новым.
     */
    @Transactional
    public void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        Set<String> sensorIds = new HashSet<>();
        event.getConditions().forEach(c -> sensorIds.add(c.getSensorId()));
        event.getActions().forEach(a -> sensorIds.add(a.getSensorId()));

        // все датчики сценария должны быть зарегистрированы в этом же хабе
        if (sensorRepository.countByIdInAndHubId(sensorIds, hubId) != sensorIds.size()) {
            log.warn("Сценарий '{}' хаба {} пропущен: в нём есть незарегистрированные датчики {}",
                    event.getName(), hubId, sensorIds);
            return;
        }

        scenarioRepository.findByHubIdAndName(hubId, event.getName())
                .ifPresent(this::deleteWithParts);

        Map<String, Sensor> sensors = sensorRepository.findAllById(sensorIds).stream()
                .collect(Collectors.toMap(Sensor::getId, Function.identity()));

        Scenario scenario = scenarioRepository.save(new Scenario(hubId, event.getName()));

        for (ScenarioConditionAvro c : event.getConditions()) {
            Condition condition = conditionRepository.save(new Condition(
                    ConditionType.valueOf(c.getType().name()),
                    ConditionOperation.valueOf(c.getOperation().name()),
                    toInteger(c.getValue())));
            scenario.getConditions().add(
                    new ScenarioCondition(scenario, sensors.get(c.getSensorId()), condition));
        }

        for (DeviceActionAvro a : event.getActions()) {
            Action action = actionRepository.save(new Action(
                    ActionType.valueOf(a.getType().name()),
                    a.getValue()));
            scenario.getActions().add(
                    new ScenarioAction(scenario, sensors.get(a.getSensorId()), action));
        }

        scenarioRepository.save(scenario);
        log.info("Сценарий '{}' хаба {} сохранён", event.getName(), hubId);
    }

    @Transactional
    public void deleteScenario(String hubId, String name) {
        scenarioRepository.findByHubIdAndName(hubId, name).ifPresent(scenario -> {
            deleteWithParts(scenario);
            log.info("Сценарий '{}' хаба {} удалён", name, hubId);
        });
    }

    /**
     * Удаляет все сценарии, в которых участвует датчик (нужно перед удалением самого датчика).
     */
    @Transactional
    public void deleteScenariosBySensorId(String sensorId) {
        List<Scenario> scenarios = scenarioRepository.findAllBySensorId(sensorId);
        scenarios.forEach(this::deleteWithParts);
    }

    /**
     * Удаляет сценарий вместе с его условиями и действиями.
     */
    private void deleteWithParts(Scenario scenario) {
        List<Long> conditionIds = scenario.getConditions().stream()
                .map(sc -> sc.getId().getConditionId())
                .toList();
        List<Long> actionIds = scenario.getActions().stream()
                .map(sa -> sa.getId().getActionId())
                .toList();

        scenarioRepository.delete(scenario);
        // flush нужен: Hibernate выполняет INSERT раньше DELETE, а у сценариев есть UNIQUE(hub_id, name),
        // и связи должны быть удалены раньше самих условий/действий
        scenarioRepository.flush();

        conditionRepository.deleteAllById(conditionIds);
        actionRepository.deleteAllById(actionIds);
        conditionRepository.flush();
    }

    /**
     * В Avro значение условия — null, int или boolean; в БД храним целым числом.
     */
    private Integer toInteger(Object value) {
        if (value instanceof Boolean b) {
            return b ? 1 : 0;
        }
        if (value instanceof Integer i) {
            return i;
        }
        return null;
    }
}
