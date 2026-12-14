package ru.yandex.practicum.analyzer.model;

import jakarta.persistence.*;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Связь «сценарий — датчик — условие». Один датчик может иметь несколько условий в сценарии.
 */
@Entity
@Table(name = "scenario_conditions")
@Getter
@Setter
@NoArgsConstructor
@EqualsAndHashCode(onlyExplicitlyIncluded = true)
public class ScenarioCondition {

    @EmbeddedId
    @EqualsAndHashCode.Include
    private ScenarioConditionId id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @MapsId("scenarioId")
    @JoinColumn(name = "scenario_id")
    private Scenario scenario;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @MapsId("sensorId")
    @JoinColumn(name = "sensor_id")
    private Sensor sensor;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @MapsId("conditionId")
    @JoinColumn(name = "condition_id")
    private Condition condition;

    public ScenarioCondition(Scenario scenario, Sensor sensor, Condition condition) {
        this.scenario = scenario;
        this.sensor = sensor;
        this.condition = condition;
        this.id = new ScenarioConditionId(scenario.getId(), sensor.getId(), condition.getId());
    }
}
