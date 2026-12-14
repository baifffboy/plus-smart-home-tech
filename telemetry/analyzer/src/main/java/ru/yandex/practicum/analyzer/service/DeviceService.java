package ru.yandex.practicum.analyzer.service;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.SensorRepository;

@Slf4j
@Service
@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
public class DeviceService {

    SensorRepository sensorRepository;
    ScenarioService scenarioService;

    @Transactional
    public void addDevice(String hubId, String sensorId) {
        // повторная обработка безопасна: если датчик уже есть, ничего не делаем
        if (sensorRepository.existsById(sensorId)) {
            return;
        }
        sensorRepository.save(new Sensor(sensorId, hubId));
        log.info("Устройство {} добавлено в хаб {}", sensorId, hubId);
    }

    @Transactional
    public void removeDevice(String hubId, String sensorId) {
        sensorRepository.findByIdAndHubId(sensorId, hubId).ifPresent(sensor -> {
            // сценарии, зависящие от датчика, без него бессмысленны
            scenarioService.deleteScenariosBySensorId(sensorId);
            sensorRepository.delete(sensor);
            log.info("Устройство {} удалено из хаба {}", sensorId, hubId);
        });
    }
}
