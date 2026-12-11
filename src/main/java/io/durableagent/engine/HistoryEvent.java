package io.durableagent.engine;

public record HistoryEvent(long id, String runId, Integer seq, EventType type, String name, String payload,
                           String workerId, long createdAt) {
}
