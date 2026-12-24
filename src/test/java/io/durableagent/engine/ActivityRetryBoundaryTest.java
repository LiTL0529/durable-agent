package io.durableagent.engine;

import io.durableagent.EngineTestSupport;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.AopTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class ActivityRetryBoundaryTest extends EngineTestSupport {
    private final AtomicInteger calls = new AtomicInteger();
    private final RetryPolicy retry = new RetryPolicy(3, Duration.ZERO, 1, Duration.ZERO);

    private WorkflowExecution execution(WorkflowStore backend, Json codec) {
        String id = store.createRun("bench", "{}", null);
        Lease lease = store.tryAcquire(new WorkflowStore.Candidate(id, 0, RunStatus.RUNNABLE, 0),
                "retry-test", 60_000).orElseThrow();
        return new WorkflowExecution(store.find(id).orElseThrow(), lease, registry.get("bench"), List.of(),
                backend, codec, metrics, clock, 0);
    }

    @Test
    void serializationFailureDoesNotRepeatTheOperation() {
        Json codec = spy(json);
        doThrow(new IllegalArgumentException("bad result")).when(codec).write("sent");
        WorkflowExecution exec = execution(store, codec);
        assertThatThrownBy(() -> exec.activity("send", String.class, retry, a -> {
            calls.incrementAndGet();
            return "sent";
        })).isInstanceOf(IllegalArgumentException.class);
        assertThat(calls).hasValue(1);
    }

    @Test
    void lostCommitResponseIsReconciledWithoutCallingAgain() {
        WorkflowStore backend = spy(AopTestUtils.<WorkflowStore>getUltimateTargetObject(store));
        WorkflowExecution exec = execution(backend, json);
        doAnswer(invocation -> {
            invocation.callRealMethod();
            throw new IllegalStateException("lost commit response");
        }).when(backend).append(eq(exec.lease()), eq(0), eq(EventType.ACTIVITY_COMPLETED), eq("send"), anyString());
        assertThat(exec.activity("send", Integer.class, retry, a -> calls.incrementAndGet())).isEqualTo(1);
        assertThat(calls).hasValue(1);
        assertThat(store.history(exec.runId())).hasSize(1);
    }

    @Test
    void uncertainWriteWithoutHistoryStopsThisOwner() {
        WorkflowStore backend = spy(AopTestUtils.<WorkflowStore>getUltimateTargetObject(store));
        WorkflowExecution exec = execution(backend, json);
        doThrow(new IllegalStateException("disconnected")).when(backend)
                .append(eq(exec.lease()), eq(0), eq(EventType.ACTIVITY_COMPLETED), eq("send"), anyString());
        assertThatThrownBy(() -> exec.activity("send", Integer.class, retry, a -> calls.incrementAndGet()))
                .isInstanceOf(EngineSignals.LeaseLost.class);
        assertThat(calls).hasValue(1);
        assertThat(store.history(exec.runId())).isEmpty();
    }

    @Test
    void businessFailureStillRetries() {
        WorkflowExecution exec = execution(store, json);
        assertThat(exec.activity("send", Integer.class, retry, a -> {
            if (calls.incrementAndGet() == 1) throw new IllegalStateException("temporary");
            return a.attempt();
        })).isEqualTo(2);
        assertThat(calls).hasValue(2);
    }
}
