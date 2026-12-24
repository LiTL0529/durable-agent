package io.durableagent.engine;

import io.durableagent.config.DurableProperties;
import io.micrometer.core.instrument.Gauge;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;

/**
 * A worker node. Any number of them can run against the same database; they coordinate only through it.
 * <ul>
 *   <li><b>poller</b>: finds runnable runs (new, woken, due timers, expired leases) and claims them with a CAS;</li>
 *   <li><b>heartbeat</b>: renews the leases of runs it executes and notices takeovers / cancellations;</li>
 *   <li><b>executions</b>: one virtual thread per run, so a run blocked on a slow LLM call costs almost nothing.</li>
 * </ul>
 */
public class WorkflowWorker implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(WorkflowWorker.class);

    private final String workerId;
    private final WorkflowStore store;
    private final WorkflowRegistry registry;
    private final Json json;
    private final EngineMetrics metrics;
    private final Clock clock;
    private final DurableProperties.Worker cfg;

    private final Semaphore slots;
    private final Map<String, WorkflowExecution> active = new ConcurrentHashMap<>();
    private final SynchronousQueue<Boolean> nudges = new SynchronousQueue<>();
    private ExecutorService executions;
    private int nextQueue; // only accessed by the poller
    private Thread poller;
    private Thread heartbeater;
    private volatile boolean running;

    public WorkflowWorker(String workerId, WorkflowStore store, WorkflowRegistry registry, Json json, EngineMetrics metrics,
                          Clock clock, DurableProperties.Worker cfg) {
        this.workerId = workerId;
        this.store = store;
        this.registry = registry;
        this.json = json;
        this.metrics = metrics;
        this.clock = clock;
        this.cfg = cfg;
        this.slots = new Semaphore(cfg.maxConcurrentRuns());
        Gauge.builder("durable.worker.active", active, Map::size).tag("worker", workerId).register(metrics.registry());
    }

    public String workerId() {
        return workerId;
    }

    public int activeRuns() {
        return active.size();
    }

    /** Wake the poller now (a run was just created or signalled on this node) instead of waiting for the next tick. */
    public void nudge() {
        nudges.offer(Boolean.TRUE);
    }

    // ------------------------------------------------------------------------------------------------ lifecycle

    @Override
    public synchronized void start() {
        if (running) return;
        running = true;
        executions = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("run-", 0).factory());
        poller = Thread.ofPlatform().name("poller-" + workerId).daemon(true).start(this::pollLoop);
        heartbeater = Thread.ofPlatform().name("heartbeat-" + workerId).daemon(true).start(this::heartbeatLoop);
        log.info("worker {} started (max {} concurrent runs, lease {})", workerId, cfg.maxConcurrentRuns(), cfg.leaseTtl());
    }

    /** Graceful stop: no new runs; in-flight executions get a grace period, then their leases simply expire. */
    @Override
    public synchronized void stop() {
        if (!running) return;
        running = false;
        poller.interrupt();
        executions.shutdown();
        try {
            if (!executions.awaitTermination(10, TimeUnit.SECONDS)) halt();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        heartbeater.interrupt();
    }

    /**
     * Simulates {@code kill -9}: everything stops immediately, nothing is released or written. Leases stay in the
     * database until they expire, which is exactly what a real crash leaves behind.
     */
    public synchronized void halt() {
        running = false;
        if (poller != null) poller.interrupt();
        if (heartbeater != null) heartbeater.interrupt();
        for (WorkflowExecution e : active.values()) {
            e.leaseLost = true;
            Thread t = e.thread;
            if (t != null) t.interrupt();
        }
        if (executions != null) executions.shutdownNow();
    }

    /** Test hook: stop renewing leases but keep executing - a "zombie" (long GC pause / network partition). */
    public void stopHeartbeats() {
        if (heartbeater != null) heartbeater.interrupt();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    // ------------------------------------------------------------------------------------------------ loops

    private void pollLoop() {
        while (running) {
            try {
                int claimed = pollOnce();
                if (claimed == 0) nudges.poll(cfg.pollInterval().toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                log.warn("poll failed: {}", e.toString());
                sleepQuietly(1000);
            }
        }
    }

    private int pollSkipLocked(int limit) {
        int claimed = 0;
        while (running && claimed < limit && slots.tryAcquire()) {
            boolean started = false;
            try {
                var lease = store.claimNext(workerId, cfg.leaseTtl().toMillis(), nextQueue, active.keySet(), registry.types());
                nextQueue = (nextQueue + 1) % 3;
                if (lease.isEmpty()) break;
                start(lease.get());
                started = true;
                claimed++;
            } finally {
                if (!started) slots.release();
            }
        }
        return claimed;
    }

    int pollOnce() {
        int free = slots.availablePermits();
        if (free == 0) return 0;
        if (cfg.claimStrategy() == DurableProperties.ClaimStrategy.SKIP_LOCKED) {
            return pollSkipLocked(Math.min(free, 100));
        }
        List<WorkflowStore.Candidate> candidates = new ArrayList<>(store.candidates(clock.millis(), Math.min(free, 100)));
        // Shuffle so that several workers polling the same backlog mostly try different rows.
        Collections.shuffle(candidates);
        int claimed = 0;
        for (WorkflowStore.Candidate c : candidates) {
            if (!running || active.containsKey(c.id())) continue;
            if (!slots.tryAcquire()) break;
            boolean started = false;
            try {
                var lease = store.tryAcquire(c, workerId, cfg.leaseTtl().toMillis());
                if (lease.isPresent()) {
                    start(lease.get());
                    started = true;
                    claimed++;
                }
            } finally {
                if (!started) slots.release();
            }
        }
        return claimed;
    }

    private void start(Lease lease) {
        metrics.scheduled(clock.millis() - lease.queuedAt());
        if (lease.recovered()) {
            metrics.recovered();
            log.info("recovering run {} (previous owner's lease expired)", lease.runId());
        }
        WorkflowRun run = store.find(lease.runId()).orElseThrow();
        Workflow<Object, Object> workflow = registry.get(run.type());
        WorkflowExecution exec = new WorkflowExecution(run, lease, workflow, store.history(run.id()), store, json, metrics,
                clock, cfg.inlineSleepThreshold().toMillis());
        active.put(run.id(), exec);
        executions.execute(() -> {
            try {
                exec.execute();
            } catch (Throwable t) {
                log.warn("execution of {} ended abnormally: {}", run.id(), t.toString());
            } finally {
                active.remove(run.id(), exec);
                slots.release();
            }
        });
    }

    private void heartbeatLoop() {
        while (running) {
            try {
                Thread.sleep(cfg.heartbeatInterval().toMillis());
            } catch (InterruptedException e) {
                return;
            }
            for (WorkflowExecution exec : active.values()) {
                if (exec.finishing) continue; // its final write is in progress; the row is about to leave RUNNING
                try {
                    WorkflowStore.Heartbeat hb = store.heartbeat(exec.lease(), cfg.leaseTtl().toMillis());
                    if (!hb.ownsLease()) {
                        exec.leaseLost = true;
                        store.audit(exec.lease().runId(), EventType.LEASE_LOST, workerId, null, workerId);
                    } else if (hb.cancelRequested()) {
                        exec.cancelRequested = true;
                    }
                } catch (Exception e) {
                    log.warn("heartbeat for {} failed: {}", exec.lease().runId(), e.toString());
                }
            }
        }
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Stop after the web server so in-flight HTTP calls finish first. */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 2000;
    }
}
