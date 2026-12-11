package io.durableagent;

import io.durableagent.engine.EventType;
import io.durableagent.engine.HistoryEvent;
import io.durableagent.engine.RunStatus;
import io.durableagent.engine.WorkflowRun;
import io.durableagent.engine.WorkflowWorker;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class EngineTest extends EngineTestSupport {

    @Test
    void runsAWorkflowToCompletion() {
        worker("w1");
        String id = client.start("test-steps", Map.of("steps", 5, "millis", 10), null);
        WorkflowRun run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(10));
        assertThat(run.output()).isEqualTo("10");
        assertThat(historyCount(id)).isEqualTo(5);
        for (int i = 0; i < 5; i++) assertThat(TestWorkflows.executions(id, "step" + i)).isEqualTo(1);
    }

    @Test
    void durableTimerSuspendsAndReplaysWithoutReExecutingSteps() {
        worker("w1");
        String id = client.start("test-sleep", Map.of(), null);
        WorkflowRun waiting = awaitStatus(id, RunStatus.WAITING, Duration.ofSeconds(5));
        assertThat(waiting.wakeAt()).isNotNull();
        assertThat(waiting.leaseOwner()).as("a suspended run holds no worker").isNull();

        WorkflowRun done = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(10));
        assertThat(done.output()).isEqualTo("\"ab\"");
        assertThat(done.executions()).as("executed twice: before and after the timer").isEqualTo(2);
        assertThat(TestWorkflows.executions(id, "before")).as("replayed, not re-run").isEqualTo(1);
        assertThat(TestWorkflows.executions(id, "after")).isEqualTo(1);
    }

    @Test
    void signalWakesAWaitingRun() {
        worker("w1");
        String id = client.start("test-signal", Map.of("timeoutMillis", 60_000), null);
        WorkflowRun waiting = awaitStatus(id, RunStatus.WAITING, Duration.ofSeconds(5));
        assertThat(waiting.waitingSignal()).isEqualTo("go");

        assertThat(client.signal(id, "go", "hello")).isTrue();
        assertThat(awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(5)).output()).isEqualTo("\"hello\"");
    }

    @Test
    void signalSentBeforeTheWorkflowWaitsIsNotLost() {
        String id = client.start("test-signal", Map.of("timeoutMillis", 60_000), null);
        assertThat(client.signal(id, "go", "early")).isTrue();
        worker("w1");
        assertThat(awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(5)).output()).isEqualTo("\"early\"");
    }

    @Test
    void signalTimeoutIsDurable() {
        worker("w1");
        String id = client.start("test-signal", Map.of("timeoutMillis", 700), null);
        assertThat(awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(10)).output()).isEqualTo("\"timeout\"");
        assertThat(store.history(id)).extracting(HistoryEvent::type)
                .containsExactly(EventType.TIMER_STARTED, EventType.SIGNAL_TIMED_OUT);
        assertThat(client.signal(id, "go", "late")).as("finished runs reject signals").isFalse();
    }

    @Test
    void sideEffectsAreRecordedOnceAndReplayed() {
        worker("w1");
        String id = client.start("test-side-effect", Map.of(), null);
        WorkflowRun run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(10));
        HistoryEvent recorded = store.history(id).get(0);
        assertThat(recorded.type()).isEqualTo(EventType.SIDE_EFFECT);
        assertThat(run.output()).isEqualTo(recorded.payload());
        assertThat(run.executions()).isEqualTo(2);
    }

    @Test
    void parallelBranchesAreRecordedIndividually() {
        worker("w1");
        String id = client.start("test-parallel", Map.of(), null);
        assertThat(awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(10)).output()).isEqualTo("\"x,ERR,z\"");
        List<HistoryEvent> h = store.history(id);
        assertThat(h).extracting(HistoryEvent::seq).containsExactly(0, 1, 2);
        assertThat(h.get(1).type()).isEqualTo(EventType.ACTIVITY_FAILED);
        assertThat(h.get(1).name()).isEqualTo("branch#1");
    }

    @Test
    void cancelStopsAWaitingRun() {
        worker("w1");
        String id = client.start("test-signal", Map.of("timeoutMillis", 60_000), null);
        awaitStatus(id, RunStatus.WAITING, Duration.ofSeconds(5));
        assertThat(client.cancel(id)).isTrue();
        assertThat(store.find(id).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
    }

    @Test
    void cancelStopsARunningRunAtItsNextStep() {
        worker("w1");
        String id = client.start("test-steps", Map.of("steps", 50, "millis", 100), null);
        await().atMost(Duration.ofSeconds(5)).until(() -> historyCount(id) >= 2);
        assertThat(client.cancel(id)).isTrue();
        awaitStatus(id, RunStatus.CANCELLED, Duration.ofSeconds(5));
        assertThat(historyCount(id)).isLessThan(50);
    }

    @Test
    void codeChangeThatBreaksReplayIsDetected() {
        TestWorkflows.flipped = false;
        worker("w1");
        String id = client.start("test-nondeterministic", Map.of(), null);
        awaitStatus(id, RunStatus.WAITING, Duration.ofSeconds(5));
        TestWorkflows.flipped = true;
        try {
            WorkflowRun run = awaitStatus(id, RunStatus.FAILED, Duration.ofSeconds(10));
            assertThat(run.error()).contains("non-determinism").contains("original").contains("renamed");
        } finally {
            TestWorkflows.flipped = false;
        }
    }

    /**
     * kill -9 in the middle of a run: the crashed worker writes nothing and releases nothing. After its lease
     * expires another worker takes over, replays the finished steps and re-executes only the step in flight.
     */
    @Test
    void crashedWorkersRunIsRecoveredByAnotherWorker() {
        WorkflowWorker a = worker("node-a");
        String id = client.start("test-steps", Map.of("steps", 6, "millis", 250), null);
        await().atMost(Duration.ofSeconds(10)).until(() -> historyCount(id) >= 2);
        a.halt();
        long doneByA = historyCount(id);

        worker("node-b");
        WorkflowRun run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(20));
        assertThat(run.output()).isEqualTo("15");

        List<HistoryEvent> h = store.history(id);
        assertThat(h).extracting(HistoryEvent::seq).containsExactly(0, 1, 2, 3, 4, 5);
        assertThat(h.subList(0, (int) doneByA)).allMatch(e -> e.workerId().equals("node-a"));
        assertThat(h.subList((int) doneByA, 6)).allMatch(e -> e.workerId().equals("node-b"));

        int totalExecutions = 0;
        for (int i = 0; i < 6; i++) {
            int n = TestWorkflows.executions(id, "step" + i);
            assertThat(n).as("step %d", i).isBetween(1, 2);
            totalExecutions += n;
        }
        assertThat(totalExecutions).as("at most the in-flight step ran twice").isLessThanOrEqualTo(7);
        assertThat(timeline(id)).extracting(HistoryEvent::type).contains(EventType.RUN_RECOVERED);
    }

    /**
     * A "zombie": the worker keeps executing but stops renewing its lease (long GC pause / network partition).
     * Another worker takes over; the zombie's next write is rejected by the fencing check, so the history never
     * contains two results for one step.
     */
    @Test
    void zombieWorkerIsFencedOffAfterTakeover() {
        WorkflowWorker zombie = worker("zombie");
        String id = client.start("test-steps", Map.of("steps", 5, "millis", 700), null);
        await().atMost(Duration.ofSeconds(10)).until(() -> historyCount(id) >= 1);
        zombie.stopHeartbeats();

        worker("successor");
        WorkflowRun run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(30));
        assertThat(run.output()).isEqualTo("10");
        List<HistoryEvent> h = store.history(id);
        assertThat(h).extracting(HistoryEvent::seq).containsExactly(0, 1, 2, 3, 4);

        int takeoverAt = -1;
        for (HistoryEvent e : h) {
            if (e.workerId().equals("successor")) {
                takeoverAt = e.seq();
                break;
            }
        }
        assertThat(takeoverAt).as("the successor wrote some steps").isPositive();
        for (HistoryEvent e : h) {
            if (e.seq() >= takeoverAt) assertThat(e.workerId()).as("no zombie write after takeover").isEqualTo("successor");
        }
        await().atMost(Duration.ofSeconds(5)).until(() -> zombie.activeRuns() == 0);
    }

    @Test
    void manyRunsAcrossSeveralWorkersAllCompleteExactlyOnce() {
        worker("n1");
        worker("n2");
        worker("n3");
        List<String> ids = new java.util.ArrayList<>();
        for (int i = 0; i < 60; i++) ids.add(client.start("test-steps", Map.of("steps", 4, "millis", 5), null));
        for (String id : ids) {
            assertThat(awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(30)).output()).isEqualTo("6");
            for (int s = 0; s < 4; s++) assertThat(TestWorkflows.executions(id, "step" + s)).isEqualTo(1);
        }
    }
}
