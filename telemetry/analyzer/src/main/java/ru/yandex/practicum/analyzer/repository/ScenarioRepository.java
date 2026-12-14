package ru.yandex.practicum.analyzer.repository;

import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.yandex.practicum.analyzer.model.Scenario;

import java.util.List;
import java.util.Optional;

public interface ScenarioRepository extends JpaRepository<Scenario, Long> {

    /**
     * Сценарии хаба сразу с условиями и действиями — они нужны при анализе снапшота.
     */
    @EntityGraph(attributePaths = {"conditions.condition", "actions.action"})
    List<Scenario> findByHubId(String hubId);

    Optional<Scenario> findByHubIdAndName(String hubId, String name);

    /**
     * Сценарии, в которых участвует датчик (в условиях или в действиях).
     */
    @Query("""
            select distinct s from Scenario s
            left join s.conditions c
            left join s.actions a
            where c.id.sensorId = :sensorId or a.id.sensorId = :sensorId
            """)
    List<Scenario> findAllBySensorId(@Param("sensorId") String sensorId);
}
