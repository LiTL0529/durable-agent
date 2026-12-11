package io.durableagent;

import io.durableagent.config.DurableProperties;
import io.durableagent.engine.EngineMetrics;
import io.durableagent.engine.HistoryEvent;
import io.durableagent.engine.Json;
import io.durableagent.engine.RunStatus;
import io.durableagent.engine.WorkflowClient;
import io.durableagent.engine.WorkflowRegistry;
import io.durableagent.engine.WorkflowRun;
import io.durableagent.engine.WorkflowStore;
import io.durableagent.engine.WorkflowWorker;
import org.junit.jupiter.api.AfterEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.awaitility.Awaitility.await;

@SpringBootTest
@ActiveProfiles("test")
@Import(TestWorkflows.class)
public abstract class EngineTestSupport {
    @Autowired
    protected WorkflowStore store;
    @Autowired
    protected WorkflowRegistry registry;
    @Autowired
    protected WorkflowClient client;
    @Autowired
    protected Json json;
    @Autowired
    protected EngineMetrics metrics;
    @Autowired
    protected Clock clock;

    private final List<WorkflowWorker> workers = new ArrayList<>();

    /** Short leases so crash tests run in seconds; inline sleep 0 so every timer really suspends the run. */
    protected WorkflowWorker worker(String id) {
        DurableProperties.Worker cfg = new DurableProperties.Worker(true, id, 50, Duration.ofMillis(50),
                Duration.ofMillis(1500), Duration.ofMillis(300), Duration.ZERO);
        WorkflowWorker w = new WorkflowWorker(id, store, registry, json, metrics, clock, cfg);
        workers.add(w);
        w.start();
        return w;
    }

    @AfterEach
    void stopWorkers() {
        workers.forEach(WorkflowWorker::halt);
        workers.clear();
    }

    protected WorkflowRun awaitStatus(String runId, RunStatus status, Duration timeout) {
        await().atMost(timeout).pollInterval(Duration.ofMillis(50))
                .until(() -> store.find(runId).orElseThrow().status() == status);
        return store.find(runId).orElseThrow();
    }

    protected long historyCount(String runId) {
        return store.history(runId).size();
    }

    protected List<HistoryEvent> timeline(String runId) {
        return store.events(runId, 0, 10_000);
    }
}
