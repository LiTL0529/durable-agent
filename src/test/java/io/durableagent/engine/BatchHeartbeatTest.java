package io.durableagent.engine;

import io.durableagent.EngineTestSupport;
import io.durableagent.config.DurableProperties;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class BatchHeartbeatTest extends EngineTestSupport {
    private Lease acquire() {
        String id = store.createRun("bench", "{}", null);
        return store.tryAcquire(new WorkflowStore.Candidate(id, 0, RunStatus.RUNNABLE, 0),
                "batch", 60_000).orElseThrow();
    }

    @Test
    void renewalDistinguishesCancellationFromStaleAndUnchangedLeases() {
        Lease held = acquire();
        Lease cancelled = acquire();
        Lease stale = new Lease(held.runId(), "batch", held.version() - 1, 0, false);
        store.requestCancel(cancelled.runId());
        assertThat(store.renew(List.of(held, stale, cancelled), 120_000))
                .containsEntry(held, new WorkflowStore.Heartbeat(true, false))
                .containsEntry(stale, new WorkflowStore.Heartbeat(false, false))
                .containsEntry(cancelled, new WorkflowStore.Heartbeat(true, true));
        assertThat(store.find(held.runId()).orElseThrow().leaseExpiresAt()).isGreaterThan(clock.millis() + 60_000);
        store.complete(held, "0");
        store.cancel(cancelled);
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedFirstChunkDoesNotFenceItsOwnersOrBlockTheNextChunk() {
        WorkflowStore backend = mock(WorkflowStore.class);
        var cfg = new DurableProperties.Worker(true, "batch", 65, Duration.ofSeconds(1),
                Duration.ofSeconds(60), Duration.ofSeconds(5), Duration.ZERO);
        var worker = new WorkflowWorker("batch", backend, registry, json, metrics, clock, cfg);
        var active = (Map<String, WorkflowExecution>) ReflectionTestUtils.getField(worker, "active");
        for (int i = 100; i < 165; i++) {
            var exec = mock(WorkflowExecution.class);
            Lease lease = new Lease(String.valueOf(i), "batch", 1, 0, false);
            when(exec.lease()).thenReturn(lease);
            active.put(lease.runId(), exec);
        }
        var calls = new AtomicInteger();
        when(backend.renew(anyList(), anyLong())).thenAnswer(invocation -> {
            List<Lease> batch = invocation.getArgument(0);
            if (calls.incrementAndGet() == 1) {
                assertThat(batch).hasSize(64);
                throw new IllegalStateException("timeout");
            }
            assertThat(batch).hasSize(1);
            return Map.of(batch.getFirst(), new WorkflowStore.Heartbeat(true, true));
        });
        worker.heartbeatOnce();
        assertThat(calls).hasValue(2);
        assertThat(active.get("100").leaseLost).isFalse();
        assertThat(active.get("164").cancelRequested).isTrue();
    }
}
