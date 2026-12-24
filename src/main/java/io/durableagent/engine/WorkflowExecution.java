package io.durableagent.engine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;

/**
 * One attempt at executing a run on one worker: replays the history, then continues from where it ended.
 * <p>
 * Every context call claims the next sequence number. If the history holds an event at that position, the call is
 * a replay: the recorded result is returned (after checking it is the same kind of step - otherwise the code is
 * non-deterministic). If not, the step executes for real and its result is appended, fenced by the lease.
 */
final class WorkflowExecution implements WorkflowContext {
    private static final Logger log = LoggerFactory.getLogger(WorkflowExecution.class);

    private final WorkflowRun run;
    private final Lease lease;
    private final Workflow<Object, Object> workflow;
    private final WorkflowStore store;
    private final Json json;
    private final EngineMetrics metrics;
    private final Clock clock;
    private final long inlineSleepMillis;

    private final Map<Integer, HistoryEvent> history = new HashMap<>();
    private final int historyEnd;
    private int nextSeq;
    private int replayedSteps;
    private final Object appendLock = new Object();

    volatile boolean leaseLost;
    volatile boolean cancelRequested;
    /** Set just before the final transition is written; the heartbeat ignores such executions. */
    volatile boolean finishing;
    volatile Thread thread;

    WorkflowExecution(WorkflowRun run, Lease lease, Workflow<Object, Object> workflow, List<HistoryEvent> events,
                      WorkflowStore store, Json json, EngineMetrics metrics, Clock clock, long inlineSleepMillis) {
        this.run = run;
        this.lease = lease;
        this.workflow = workflow;
        this.store = store;
        this.json = json;
        this.metrics = metrics;
        this.clock = clock;
        this.inlineSleepMillis = inlineSleepMillis;
        int max = -1;
        for (HistoryEvent e : events) {
            history.put(e.seq(), e);
            max = Math.max(max, e.seq());
        }
        this.historyEnd = max + 1;
        this.cancelRequested = run.cancelRequested();
    }

    Lease lease() {
        return lease;
    }

    /** Runs the workflow code once and records how this attempt ended. */
    void execute() {
        thread = Thread.currentThread();
        try {
            Object input = json.read(run.input(), workflow.inputType());
            Object output = workflow.run(this, input);
            finishing = true;
            store.complete(lease, json.write(output));
            metrics.finished("COMPLETED");
        } catch (EngineSignals.Suspend s) {
            finishing = true;
            store.suspend(lease, s.wakeAt, s.waitingSignal);
        } catch (EngineSignals.Cancelled c) {
            finishing = true;
            store.cancel(lease);
            metrics.finished("CANCELLED");
        } catch (EngineSignals.LeaseLost | LeaseLostException l) {
            onLeaseLost();
        } catch (EngineSignals.NonDeterminism n) {
            log.error("run {} is non-deterministic: {}", run.id(), n.getMessage());
            failQuietly("non-determinism: " + n.getMessage());
        } catch (Exception | AssertionError e) {
            if (leaseLost || Thread.currentThread().isInterrupted()) {
                onLeaseLost();
                return;
            }
            log.warn("run {} failed: {}", run.id(), e.toString());
            failQuietly(e.getClass().getSimpleName() + ": " + e.getMessage());
        } finally {
            if (replayedSteps > 0) metrics.replayed(replayedSteps);
        }
    }

    private void failQuietly(String error) {
        finishing = true;
        try {
            store.fail(lease, error);
            metrics.finished("FAILED");
        } catch (LeaseLostException e) {
            onLeaseLost();
        }
    }

    private void onLeaseLost() {
        // A newer owner exists (or this worker was halted). Write nothing: the new owner replays from the history.
        log.warn("run {} lease v{} lost on {}, abandoning this execution", run.id(), lease.version(), lease.workerId());
        metrics.leaseLost();
    }

    // ------------------------------------------------------------------------------------------------ context API

    @Override
    public String runId() {
        return run.id();
    }

    @Override
    public boolean isReplaying() {
        return nextSeq < historyEnd;
    }

    @Override
    public void log(String message) {
        if (isReplaying()) return;
        checkpoint();
        store.audit(run.id(), EventType.LOG, null, message, lease.workerId());
    }

    @Override
    public <T> T activity(String name, Class<T> type, RetryPolicy retry, ActivityFunction<T> fn) {
        int seq = nextSeq++;
        HistoryEvent recorded = replay(seq, name, EventType.ACTIVITY_COMPLETED, EventType.ACTIVITY_FAILED);
        if (recorded != null) {
            if (recorded.type() == EventType.ACTIVITY_FAILED) throw new ActivityFailedException(name, recorded.payload());
            return json.read(recorded.payload(), type);
        }
        ActivityOutcome<T> outcome = runActivity(seq, name, retry, fn);
        if (!outcome.isOk()) throw new ActivityFailedException(name, outcome.error());
        return outcome.value();
    }

    @Override
    public <T> List<ActivityOutcome<T>> parallel(String name, Class<T> type, RetryPolicy retry, List<ActivityFunction<T>> fns) {
        int base = nextSeq;
        nextSeq += fns.size();
        List<ActivityOutcome<T>> results = new ArrayList<>(fns.size());
        List<Future<ActivityOutcome<T>>> pending = new ArrayList<>(fns.size());
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < fns.size(); i++) {
                int seq = base + i;
                String branch = name + "#" + i;
                HistoryEvent recorded = replay(seq, branch, EventType.ACTIVITY_COMPLETED, EventType.ACTIVITY_FAILED);
                if (recorded != null) {
                    ActivityOutcome<T> o = recorded.type() == EventType.ACTIVITY_COMPLETED
                            ? ActivityOutcome.ok(json.read(recorded.payload(), type))
                            : ActivityOutcome.failed(recorded.payload());
                    pending.add(java.util.concurrent.CompletableFuture.completedFuture(o));
                } else {
                    ActivityFunction<T> fn = fns.get(i);
                    pending.add(pool.submit(() -> runActivity(seq, branch, retry, fn)));
                }
            }
            for (Future<ActivityOutcome<T>> f : pending) {
                try {
                    results.add(f.get());
                } catch (java.util.concurrent.ExecutionException e) {
                    if (e.getCause() instanceof Error err) throw err; // LeaseLost / Cancelled from a branch
                    throw new IllegalStateException(e.getCause());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new EngineSignals.LeaseLost("interrupted");
                }
            }
        }
        return results;
    }

    /** Executes one activity with retries and records its final outcome. */
    private <T> ActivityOutcome<T> runActivity(int seq, String name, RetryPolicy retry, ActivityFunction<T> fn) {
        String key = run.id() + ":" + seq;
        String lastError = null;
        for (int attempt = 1; attempt <= retry.maxAttempts(); attempt++) {
            checkpoint();
            long t0 = System.nanoTime();
            metrics.activityExecuted(name.contains("#") ? name.substring(0, name.indexOf('#')) : name);
            T value;
            try {
                value = fn.apply(new ActivityContext(run.id(), seq, key, attempt));
            } catch (LeaseLostException e) {
                throw e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new EngineSignals.LeaseLost("interrupted");
            } catch (Exception e) {
                lastError = e.getClass().getSimpleName() + ": " + e.getMessage();
                if (leaseLost) throw new EngineSignals.LeaseLost("lease lost during activity " + name);
                if (e instanceof NonRetryableException || attempt == retry.maxAttempts()) break;
                log.info("run {} activity {} attempt {} failed ({}), retrying", run.id(), name, attempt, lastError);
                pause(retry.backoff(attempt).toMillis());
                continue;
            }
            // The external operation already returned. Only fn.apply belongs inside the retry boundary.
            metrics.activity(System.nanoTime() - t0);
            record(seq, EventType.ACTIVITY_COMPLETED, name, json.write(value));
            return ActivityOutcome.ok(value);
        }
        record(seq, EventType.ACTIVITY_FAILED, name, lastError);
        return ActivityOutcome.failed(lastError);
    }

    @Override
    public void sleep(Duration duration) {
        long fireAt = timerStart("sleep", duration);
        int seq = nextSeq++;
        if (replay(seq, "sleep", EventType.TIMER_FIRED) != null) return;
        checkpoint();
        long remaining = fireAt - clock.millis();
        if (remaining > 0 && remaining <= inlineSleepMillis) {
            // short timers: waiting in place is cheaper than a suspend/replay round trip
            pause(remaining);
            remaining = 0;
        }
        if (remaining <= 0) {
            record(seq, EventType.TIMER_FIRED, "sleep", null);
            return;
        }
        throw new EngineSignals.Suspend(fireAt, null);
    }

    @Override
    public <T> Optional<T> awaitSignal(String name, Class<T> type, Duration timeout) {
        Long deadline = timeout == null ? null : timerStart("timeout:" + name, timeout);
        int seq = nextSeq++;
        HistoryEvent recorded = replay(seq, name, EventType.SIGNAL_RECEIVED, EventType.SIGNAL_TIMED_OUT);
        if (recorded != null) {
            return recorded.type() == EventType.SIGNAL_RECEIVED ? Optional.ofNullable(json.read(recorded.payload(), type)) : Optional.empty();
        }
        checkpoint();
        Optional<String> payload = store.consumeSignal(lease, seq, name);
        if (payload.isPresent()) {
            metrics.step(EventType.SIGNAL_RECEIVED);
            return Optional.ofNullable(json.read(payload.get(), type));
        }
        if (deadline != null && clock.millis() >= deadline) {
            record(seq, EventType.SIGNAL_TIMED_OUT, name, null);
            return Optional.empty();
        }
        throw new EngineSignals.Suspend(deadline, name);
    }

    @Override
    public <T> T sideEffect(String name, Class<T> type, Supplier<T> supplier) {
        int seq = nextSeq++;
        HistoryEvent recorded = replay(seq, name, EventType.SIDE_EFFECT);
        if (recorded != null) return json.read(recorded.payload(), type);
        checkpoint();
        T value = supplier.get();
        record(seq, EventType.SIDE_EFFECT, name, json.write(value));
        return value;
    }

    // ------------------------------------------------------------------------------------------------ internals

    /** Records (or replays) a TIMER_STARTED step and returns its fire time. */
    private long timerStart(String name, Duration duration) {
        int seq = nextSeq++;
        HistoryEvent recorded = replay(seq, name, EventType.TIMER_STARTED);
        if (recorded != null) return Long.parseLong(recorded.payload());
        checkpoint();
        long fireAt = clock.millis() + duration.toMillis();
        record(seq, EventType.TIMER_STARTED, name, Long.toString(fireAt));
        return fireAt;
    }

    /** Returns the recorded event at {@code seq}, verifying it is the step the code is asking for now. */
    private HistoryEvent replay(int seq, String name, EventType... allowed) {
        HistoryEvent e = history.get(seq);
        if (e == null) {
            // Not recorded yet. Gaps are legal: a crash in the middle of parallel() leaves some branches recorded
            // and others not; the missing ones simply execute now.
            return null;
        }
        if (!Set.of(allowed).contains(e.type()) || !name.equals(e.name())) {
            throw new EngineSignals.NonDeterminism("at seq " + seq + " the code asked for " + List.of(allowed) + " '" + name
                    + "' but the history recorded " + e.type() + " '" + e.name() + "'");
        }
        replayedSteps++;
        return e;
    }

    private void record(int seq, EventType type, String name, String payload) {
        checkpoint();
        // parallel branches append concurrently; serialising them keeps event ids in commit order per run
        synchronized (appendLock) {
            try {
                store.append(lease, seq, type, name, payload);
            } catch (LeaseLostException lost) {
                throw lost;
            } catch (RuntimeException uncertain) {
                // A commit acknowledgement can be lost. Continue only on an exact match for this owner.
                boolean committed;
                try {
                    committed = store.hasRecorded(lease, seq, type, name, payload);
                } catch (RuntimeException lookupFailure) {
                    uncertain.addSuppressed(lookupFailure);
                    committed = false;
                }
                if (!committed) {
                    log.warn("run {} step {} append unconfirmed; leaving recovery to the next owner",
                            run.id(), seq, uncertain);
                    throw new EngineSignals.LeaseLost("unknown append outcome");
                }
            }
        }
        metrics.step(type);
    }

    private void checkpoint() {
        if (leaseLost) throw new EngineSignals.LeaseLost("lease lost");
        if (Thread.currentThread().isInterrupted() && thread == Thread.currentThread()) {
            throw new EngineSignals.LeaseLost("interrupted");
        }
        if (cancelRequested) throw new EngineSignals.Cancelled();
    }

    private void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EngineSignals.LeaseLost("interrupted");
        }
    }
}
