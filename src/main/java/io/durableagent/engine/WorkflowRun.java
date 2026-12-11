package io.durableagent.engine;

public record WorkflowRun(String id, String type, RunStatus status, String input, String output, String error,
                          String leaseOwner, long leaseVersion, Long leaseExpiresAt, Long wakeAt, String waitingSignal,
                          boolean cancelRequested, String callbackUrl, int executions,
                          long queuedAt, long createdAt, long updatedAt) {
}
