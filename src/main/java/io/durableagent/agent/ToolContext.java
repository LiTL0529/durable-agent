package io.durableagent.agent;

/** @param idempotencyKey identical across retries and across re-execution after a crash */
public record ToolContext(String runId, String idempotencyKey, int attempt) {
}
