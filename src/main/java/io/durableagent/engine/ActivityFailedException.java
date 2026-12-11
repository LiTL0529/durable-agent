package io.durableagent.engine;

/** An activity failed after all retries. Workflow code may catch it; on replay it is thrown again identically. */
public class ActivityFailedException extends RuntimeException {
    public ActivityFailedException(String activity, String error) {
        super("activity '" + activity + "' failed: " + error);
    }
}
