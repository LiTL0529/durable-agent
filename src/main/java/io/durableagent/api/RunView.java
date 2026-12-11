package io.durableagent.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.durableagent.engine.HistoryEvent;
import io.durableagent.engine.Json;
import io.durableagent.engine.WorkflowRun;

public final class RunView {
    private RunView() {
    }

    public record Run(String id, String type, String status, JsonNode input, JsonNode output, String error,
                      String leaseOwner, long leaseVersion, String waitingSignal, Long wakeAt, int executions,
                      long createdAt, long updatedAt) {
    }

    public record Event(long id, Integer seq, String type, String name, String payload, String workerId, long createdAt) {
    }

    static Run of(WorkflowRun r, Json json) {
        return new Run(r.id(), r.type(), r.status().name(), tree(r.input(), json), tree(r.output(), json), r.error(),
                r.leaseOwner(), r.leaseVersion(), r.waitingSignal(), r.wakeAt(), r.executions(), r.createdAt(), r.updatedAt());
    }

    static Event of(HistoryEvent e) {
        String p = e.payload();
        if (p != null && p.length() > 4000) p = p.substring(0, 4000) + "...";
        return new Event(e.id(), e.seq(), e.type().name(), e.name(), p, e.workerId(), e.createdAt());
    }

    private static JsonNode tree(String s, Json json) {
        if (s == null) return null;
        try {
            return json.tree(s);
        } catch (IllegalArgumentException e) {
            return json.mapper().getNodeFactory().textNode(s);
        }
    }
}
