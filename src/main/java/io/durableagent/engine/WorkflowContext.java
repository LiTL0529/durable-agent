package io.durableagent.engine;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/** Everything a workflow may do that is not pure computation. Each call is one step in the durable history. */
public interface WorkflowContext {

    String runId();

    /** Runs {@code fn} at most once successfully per history position, with retries; replays return the recorded result. */
    <T> T activity(String name, Class<T> type, RetryPolicy retry, ActivityFunction<T> fn);

    default <T> T activity(String name, Class<T> type, ActivityFunction<T> fn) {
        return activity(name, type, RetryPolicy.DEFAULT, fn);
    }

    /** Runs activities concurrently. Each branch is its own history entry; failures are returned, not thrown. */
    <T> List<ActivityOutcome<T>> parallel(String name, Class<T> type, RetryPolicy retry, List<ActivityFunction<T>> fns);

    /** Durable sleep: survives restarts. Long sleeps suspend the run and free the worker. */
    void sleep(Duration duration);

    /** Waits for an external signal (e.g. a human approval). Empty when the timeout elapses first. */
    <T> Optional<T> awaitSignal(String name, Class<T> type, Duration timeout);

    /** Records a non-deterministic value once (time, random, ids) so replays see the same value. */
    <T> T sideEffect(String name, Class<T> type, Supplier<T> supplier);

    default long currentTimeMillis() {
        return sideEffect("now", Long.class, System::currentTimeMillis);
    }

    /** True while the engine is re-running code whose effects are already in the history. */
    boolean isReplaying();

    /**
     * Appends a human-readable line to the run's timeline. Skipped while replaying recorded steps; a line written
     * after the last recorded step may appear twice if the worker crashes right after it (logs are not history).
     */
    void log(String message);
}
