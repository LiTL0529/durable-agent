package io.durableagent.engine;

public enum RunStatus {
    RUNNABLE, RUNNING, WAITING, COMPLETED, FAILED, CANCELLED;

    public boolean terminal() {
        return this == COMPLETED || this == FAILED || this == CANCELLED;
    }
}
