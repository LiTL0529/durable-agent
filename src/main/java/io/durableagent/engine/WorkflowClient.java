package io.durableagent.engine;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.Optional;

/** Entry point for application code and the REST API: start runs, send signals, cancel. */
@Component
public class WorkflowClient {
    private final WorkflowStore store;
    private final WorkflowRegistry registry;
    private final Json json;
    private final ObjectProvider<WorkflowWorker> localWorker;

    public WorkflowClient(WorkflowStore store, WorkflowRegistry registry, Json json, ObjectProvider<WorkflowWorker> localWorker) {
        this.store = store;
        this.registry = registry;
        this.json = json;
        this.localWorker = localWorker;
    }

    public String start(String type, Object input, String callbackUrl) {
        Workflow<Object, Object> w = registry.get(type);
        Object typed = input instanceof String s ? json.read(s, w.inputType()) : json.mapper().convertValue(input, w.inputType());
        String id = store.createRun(type, json.write(typed), callbackUrl);
        localWorker.ifAvailable(WorkflowWorker::nudge);
        return id;
    }

    public boolean signal(String runId, String name, Object payload) {
        boolean ok = store.signal(runId, name, json.write(payload));
        if (ok) localWorker.ifAvailable(WorkflowWorker::nudge);
        return ok;
    }

    public boolean cancel(String runId) {
        return store.requestCancel(runId);
    }

    public Optional<WorkflowRun> get(String runId) {
        return store.find(runId);
    }
}
