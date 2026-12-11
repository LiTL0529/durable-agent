package io.durableagent.engine;

/**
 * @param idempotencyKey stable across retries <em>and</em> across re-execution after a crash ({@code runId:seq}),
 *                       so external side effects can be de-duplicated by the receiving system
 */
public record ActivityContext(String runId, int seq, String idempotencyKey, int attempt) {
}
