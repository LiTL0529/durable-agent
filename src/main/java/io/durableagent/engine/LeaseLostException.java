package io.durableagent.engine;

public class LeaseLostException extends RuntimeException {
    public LeaseLostException(String runId, long version) {
        super("lease on run " + runId + " (version " + version + ") is no longer held");
    }
}
