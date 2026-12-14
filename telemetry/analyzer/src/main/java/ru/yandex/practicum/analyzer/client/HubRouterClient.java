package ru.yandex.practicum.analyzer.client;

import com.google.protobuf.Timestamp;
import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

import java.time.Instant;

/**
 * Отправляет команды устройствам через gRPC-сервис Hub Router.
 */
@Slf4j
@Service
public class HubRouterClient {

    private final HubRouterControllerBlockingStub hubRouterClient;

    public HubRouterClient(@GrpcClient("hub-router") HubRouterControllerBlockingStub hubRouterClient) {
        this.hubRouterClient = hubRouterClient;
    }

    public void sendAction(String hubId, String scenarioName, ScenarioAction scenarioAction) {
        Action action = scenarioAction.getAction();

        DeviceActionProto.Builder actionProto = DeviceActionProto.newBuilder()
                .setSensorId(scenarioAction.getId().getSensorId())
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            actionProto.setValue(action.getValue());
        }

        Instant now = Instant.now();
        DeviceActionRequest request = DeviceActionRequest.newBuilder()
                .setHubId(hubId)
                .setScenarioName(scenarioName)
                .setAction(actionProto)
                .setTimestamp(Timestamp.newBuilder()
                        .setSeconds(now.getEpochSecond())
                        .setNanos(now.getNano()))
                .build();

        try {
            hubRouterClient.handleDeviceAction(request);
            log.info("Команда отправлена: хаб={}, сценарий={}, устройство={}, действие={}",
                    hubId, scenarioName, scenarioAction.getId().getSensorId(), action.getType());
        } catch (StatusRuntimeException e) {
            // сбой отправки одной команды не должен останавливать обработку снапшотов
            log.error("Не удалось отправить команду в Hub Router: хаб={}, сценарий={}",
                    hubId, scenarioName, e);
        }
    }
}
