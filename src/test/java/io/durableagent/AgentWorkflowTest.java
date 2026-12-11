package io.durableagent;

import io.durableagent.agent.AgentWorkflow;
import io.durableagent.agent.Approval;
import io.durableagent.engine.EventType;
import io.durableagent.engine.HistoryEvent;
import io.durableagent.engine.RunStatus;
import io.durableagent.engine.WorkflowRun;
import io.durableagent.engine.WorkflowWorker;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class AgentWorkflowTest extends EngineTestSupport {
    private static final String TASK = "调研：长时间运行的 AI Agent 如何做到崩溃恢复";

    private long sentEmails(String runId) {
        return store.jdbc().queryForObject("SELECT COUNT(*) FROM sent_email WHERE run_id = ?", Long.class, runId);
    }

    private long llmCalls(String runId) {
        return store.history(runId).stream().filter(e -> e.name().equals("llm")).count();
    }

    @Test
    void researchAgentSearchesFetchesInParallelAndWritesAReport() throws Exception {
        worker("w1");
        String id = client.start(AgentWorkflow.TYPE, Map.of("task", TASK), null);
        WorkflowRun run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(20));

        assertThat(json.tree(run.output()).path("answer").asText()).contains("report");
        List<HistoryEvent> h = store.history(id);
        assertThat(h.stream().map(HistoryEvent::name).toList())
                .containsExactly("llm", "tool:1#0", "llm", "tool:2#0", "tool:2#1", "tool:2#2", "llm", "tool:3#0", "llm");
        Path report = Path.of("target/test-data/reports/" + id + ".md");
        assertThat(Files.readString(report)).contains("# Research").contains("## Sources").contains("https://kb.local/");
    }

    @Test
    void sideEffectWaitsForHumanApprovalAndIsDeliveredOnce() {
        worker("w1");
        String id = client.start(AgentWorkflow.TYPE, Map.of("task", TASK, "notifyEmail", "lead@example.com"), null);

        WorkflowRun waiting = awaitStatus(id, RunStatus.WAITING, Duration.ofSeconds(20));
        assertThat(waiting.waitingSignal()).startsWith("approval:");
        assertThat(sentEmails(id)).as("nothing sent before approval").isZero();

        client.signal(id, waiting.waitingSignal(), new Approval(true, "looks good"));
        WorkflowRun run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(20));
        assertThat(json.tree(run.output()).path("answer").asText()).contains("emailed to lead@example.com");
        assertThat(sentEmails(id)).isEqualTo(1);
    }

    @Test
    void rejectedSideEffectIsNotExecuted() {
        worker("w1");
        String id = client.start(AgentWorkflow.TYPE, Map.of("task", TASK, "notifyEmail", "lead@example.com"), null);
        WorkflowRun waiting = awaitStatus(id, RunStatus.WAITING, Duration.ofSeconds(20));

        client.signal(id, waiting.waitingSignal(), new Approval(false, "wrong recipient"));
        WorkflowRun run = awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(20));
        assertThat(json.tree(run.output()).path("answer").asText()).contains("was not sent").contains("wrong recipient");
        assertThat(sentEmails(id)).isZero();
    }

    /**
     * The headline demo as a test: kill the worker in the middle of an agent run. The run finishes on another
     * worker, LLM calls already made are not paid for again, and the email still goes out exactly once.
     */
    @Test
    void agentSurvivesAWorkerCrashWithoutRepeatingWork() {
        WorkflowWorker a = worker("node-a");
        String id = client.start(AgentWorkflow.TYPE, Map.of("task", TASK, "notifyEmail", "lead@example.com"), null);
        await().atMost(Duration.ofSeconds(20)).until(() -> llmCalls(id) >= 2);
        a.halt();
        long llmBeforeCrash = llmCalls(id);

        worker("node-b");
        WorkflowRun waiting = awaitStatus(id, RunStatus.WAITING, Duration.ofSeconds(30));
        client.signal(id, waiting.waitingSignal(), new Approval(true, null));
        awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(30));

        List<HistoryEvent> llmEvents = store.history(id).stream().filter(e -> e.name().equals("llm")).toList();
        assertThat(llmEvents).hasSize(5);
        assertThat(llmEvents.subList(0, (int) llmBeforeCrash)).allMatch(e -> e.workerId().equals("node-a"));
        assertThat(timeline(id)).extracting(HistoryEvent::type).contains(EventType.RUN_RECOVERED);
        assertThat(sentEmails(id)).isEqualTo(1);
    }
}
