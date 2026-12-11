package io.durableagent.engine;

/**
 * Proof of ownership of a run. {@code version} is a fencing token: every write by the owner is conditional on the
 * row still carrying this version, so a stale owner (GC pause, network partition) can never write after a takeover.
 */
public record Lease(String runId, String workerId, long version, long queuedAt, boolean recovered) {
}
