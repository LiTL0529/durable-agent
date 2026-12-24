package io.durableagent;

import io.durableagent.agent.AgentBulkhead;
import io.durableagent.agent.AgentWorkflow;
import io.durableagent.agent.Approval;
import io.durableagent.engine.NonRetryableException;
import io.durableagent.engine.RunStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

class AgentBudgetTest extends EngineTestSupport {
    private static final String TASK = "调研：长时间运行的 AI Agent 如何做到崩溃恢复";

    @Test
    void confirmedUsageStopsTheNextModelStep() {
        worker("token-test");
        String id = client.start(AgentWorkflow.TYPE, Map.of("task", TASK, "maxTotalTokens", 1), null);
        var run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(15));
        assertThat(json.tree(run.output()).path("stopReason").asText()).isEqualTo("token_budget_exceeded");
        assertThat(json.tree(run.output()).path("llmCalls").asInt()).isOne();
    }

    @Test
    void approvalAfterBudgetExpiryDoesNotStartEmail() {
        worker("deadline-test");
        String id = client.start(AgentWorkflow.TYPE, Map.of("task", TASK, "notifyEmail", "lead@example.com",
                "maxDurationSeconds", 3, "approvalTimeoutSeconds", 60), null);
        var waiting = awaitStatus(id, RunStatus.WAITING, Duration.ofSeconds(15));
        long start = Long.parseLong(store.history(id).getFirst().payload());
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> System.currentTimeMillis() >= start + 3000);
        client.signal(id, waiting.waitingSignal(), new Approval(true, "approved"));
        var run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(15));
        var result = json.tree(run.output());
        assertThat(result.path("stopReason").asText()).isEqualTo("time_budget_exceeded");
        assertThat(result.path("replayHits").asInt()).isPositive();
        assertThat(store.jdbc().queryForObject("SELECT COUNT(*) FROM sent_email WHERE run_id=?", Long.class, id))
                .isZero();
    }

    @Test
    void toolSaturationLeavesModelCapacityAndDeadlineStopsNewWork() throws Exception {
        var gates = new AgentBulkhead(1, 1, 2000, 2000, new SimpleMeterRegistry());
        var started = new AtomicInteger();
        gates.executeTool(null, () -> {
            assertThat(gates.executeLlm(null, () -> 42)).isEqualTo(42);
            assertThatThrownBy(() -> gates.executeTool(System.currentTimeMillis() + 100, started::incrementAndGet))
                    .isInstanceOf(NonRetryableException.class).hasMessage("time_budget_exceeded");
            return null;
        });
        assertThat(started).hasValue(0);
        assertThat(gates.availableToolPermits()).isOne();
    }
}
