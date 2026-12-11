package io.durableagent.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.durableagent.engine.EventType;
import io.durableagent.engine.Json;
import io.durableagent.engine.WorkflowRegistry;
import io.durableagent.engine.WorkflowStore;
import io.durableagent.engine.WorkflowWorker;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class ClusterController {
    private final WorkflowStore store;
    private final WorkflowRegistry registry;
    private final ObjectProvider<WorkflowWorker> worker;
    private final Json json;
    private final Clock clock;

    public ClusterController(WorkflowStore store, WorkflowRegistry registry, ObjectProvider<WorkflowWorker> worker, Json json, Clock clock) {
        this.store = store;
        this.registry = registry;
        this.worker = worker;
        this.json = json;
        this.clock = clock;
    }

    @GetMapping("/cluster")
    public Map<String, Object> cluster() {
        Map<String, Object> out = new LinkedHashMap<>();
        WorkflowWorker w = worker.getIfAvailable();
        out.put("thisNode", w == null ? null : w.workerId());
        out.put("activeRunsOnThisNode", w == null ? 0 : w.activeRuns());
        out.put("runningByWorker", store.runningByWorker());
        out.put("workflowTypes", registry.types());
        return out;
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        long now = clock.millis();
        long steps10s = store.historyEventsSince(now - 10_000);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("runsByStatus", store.countByStatus());
        out.put("stepsLast10s", steps10s);
        out.put("stepsPerSecond", steps10s / 10.0);
        out.put("recoveries", store.countEvents(EventType.RUN_RECOVERED));
        out.put("leaseLost", store.countEvents(EventType.LEASE_LOST));
        return out;
    }

    /**
     * Consistency check after a chaos test. For every completed bench run: exactly {@code steps} activity results,
     * seq 0..steps-1 without gaps or duplicates, correct output. And no email was delivered twice.
     */
    @GetMapping("/verify")
    public Map<String, Object> verify() {
        Map<String, long[]> agg = new HashMap<>();
        store.jdbc().query("""
                        SELECT e.run_id, COUNT(*), COUNT(DISTINCT e.seq), MIN(e.seq), MAX(e.seq)
                          FROM workflow_event e JOIN workflow_run r ON r.id = e.run_id
                         WHERE r.workflow_type = 'bench' AND r.status = 'COMPLETED' AND e.seq IS NOT NULL
                           AND e.event_type = 'ACTIVITY_COMPLETED'
                         GROUP BY e.run_id""",
                rs -> {
                    agg.put(rs.getString(1), new long[]{rs.getLong(2), rs.getLong(3), rs.getLong(4), rs.getLong(5)});
                });
        List<String> violations = new ArrayList<>();
        int checked = 0;
        for (Map<String, Object> row : store.jdbc().queryForList(
                "SELECT id, input, output FROM workflow_run WHERE workflow_type = 'bench' AND status = 'COMPLETED'")) {
            checked++;
            String id = (String) row.get("id");
            JsonNode input = json.tree(String.valueOf(row.get("input")));
            int steps = input.path("steps").asInt();
            long[] a = agg.getOrDefault(id, new long[]{0, 0, -1, -1});
            long expectedSum = (long) steps * (steps - 1) / 2;
            long output = Long.parseLong(String.valueOf(row.get("output")));
            if (a[0] != steps || a[1] != steps || (steps > 0 && (a[2] != 0 || a[3] != steps - 1)) || output != expectedSum) {
                violations.add(id + ": steps=" + steps + " events=" + a[0] + " distinctSeq=" + a[1] + " output=" + output);
            }
        }
        List<String> duplicateEmails = store.jdbc().queryForList(
                "SELECT run_id FROM sent_email GROUP BY run_id HAVING COUNT(*) > 1", String.class);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("completedBenchRunsChecked", checked);
        out.put("violations", violations);
        out.put("runsWithDuplicateEmails", duplicateEmails);
        out.put("ok", violations.isEmpty() && duplicateEmails.isEmpty());
        return out;
    }
}
