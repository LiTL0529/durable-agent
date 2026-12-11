package io.durableagent.engine;

/**
 * Control-flow signals that unwind workflow code. They extend {@link Error}, not Exception, so that a
 * {@code catch (Exception e)} in user workflow code cannot swallow them.
 */
public final class EngineSignals {
    private EngineSignals() {
    }

    /** The run must wait (timer and/or signal). The worker persists WAITING and lets go of the run. */
    public static final class Suspend extends Error {
        final Long wakeAt;
        final String waitingSignal;

        Suspend(Long wakeAt, String waitingSignal) {
            super(null, null, false, false);
            this.wakeAt = wakeAt;
            this.waitingSignal = waitingSignal;
        }
    }

    /** This worker no longer owns the run (lease expired and was taken over, or the worker was halted). */
    public static final class LeaseLost extends Error {
        LeaseLost(String message) {
            super(message, null, false, false);
        }
    }

    public static final class Cancelled extends Error {
        Cancelled() {
            super("cancelled", null, false, false);
        }
    }

    /** Replayed code asked for a different step than the history recorded: the workflow code changed. */
    public static final class NonDeterminism extends Error {
        NonDeterminism(String message) {
            super(message);
        }
    }
}
