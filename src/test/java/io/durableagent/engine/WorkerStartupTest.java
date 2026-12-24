package io.durableagent.engine;

import io.durableagent.EngineTestSupport;
import io.durableagent.config.DurableProperties;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerStartupTest extends EngineTestSupport {
    @Test
    void historyFailureReleasesLeaseAndPermit() {
        checkCleanup(true);
    }

    @Test
    void executorRejectionAlsoUnregistersTheExecution() {
        checkCleanup(false);
    }

    private void checkCleanup(boolean failHistory) {
        String id = store.createRun("bench", "{}", null);
        WorkflowStore backend = spy(AopTestUtils.<WorkflowStore>getUltimateTargetObject(store));
        var candidate = new WorkflowStore.Candidate(id, 0, RunStatus.RUNNABLE, 0);
        doReturn(List.of(candidate)).when(backend).candidates(anyLong(), anyInt());
        if (failHistory) doThrow(new IllegalStateException("history")).when(backend).history(id);

        var cfg = new DurableProperties.Worker(true, "startup", 1, Duration.ofSeconds(1),
                Duration.ofSeconds(60), Duration.ofSeconds(5), Duration.ZERO);
        var worker = new WorkflowWorker("startup", backend, registry, json, metrics, clock, cfg);
        ExecutorService executor = mock(ExecutorService.class);
        doThrow(new RejectedExecutionException("closed")).when(executor).execute(any());
        // A single synchronous poll eliminates races with a subsequent claim or heartbeat.
        ReflectionTestUtils.setField(worker, "executions", executor);
        ReflectionTestUtils.setField(worker, "running", true);
        assertThatThrownBy(worker::pollOnce).hasMessage(failHistory ? "history" : "closed");
        assertThat(worker.activeRuns()).isZero();
        var slots = (Semaphore) ReflectionTestUtils.getField(worker, "slots");
        assertThat(slots.availablePermits()).isOne();
        WorkflowRun released = store.find(id).orElseThrow();
        assertThat(released.status()).isEqualTo(RunStatus.RUNNABLE);
        assertThat(released.leaseOwner()).isNull();
        assertThat(released.leaseExpiresAt()).isNull();

        var next = new WorkflowStore.Candidate(id, released.leaseVersion(), RunStatus.RUNNABLE, 0);
        Lease replacement = store.tryAcquire(next, "other", 60_000).orElseThrow();
        assertThat(store.releaseUnstarted(new Lease(id, "startup", released.leaseVersion(), 0, false))).isFalse();
        store.complete(replacement, "0");
    }
}
