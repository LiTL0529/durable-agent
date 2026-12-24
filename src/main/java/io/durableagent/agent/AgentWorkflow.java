package io.durableagent.agent;

import com.fasterxml.jackson.databind.JsonNode;
import io.durableagent.engine.ActivityFailedException;
import io.durableagent.engine.ActivityFunction;
import io.durableagent.engine.ActivityOutcome;
import io.durableagent.engine.Json;
import io.durableagent.engine.NonRetryableException;
import io.durableagent.engine.RetryPolicy;
import io.durableagent.engine.Workflow;
import io.durableagent.engine.WorkflowContext;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * A tool-using agent loop on top of the durable runtime.
 * <p>
 * Every LLM call and every tool call is an activity isolated by node-local bulkheads, with per-run token/time
 * budgets and separate accounting for live attempts, confirmed tokens, unknown usage, and replay hits.
 */
@Component
public class AgentWorkflow implements Workflow<AgentInput, AgentResult> {
    public static final String TYPE = "research-agent";
    static final RetryPolicy LLM_RETRY = new RetryPolicy(4, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(20));
    static final RetryPolicy TOOL_RETRY = new RetryPolicy(3, Duration.ofMillis(500), 2.0, Duration.ofSeconds(5));
    static final String SYSTEM_PROMPT = """
            You are a research agent. Use web_search to find sources, fetch_page to read the most relevant ones
            (you may fetch several in parallel), then write_report with a concise markdown report citing the sources.
            Only call send_email if the user asked for the report to be emailed. Finish with a short answer.""";

    private final LlmClient llm;
    private final ToolRegistry tools;
    private final AgentBulkhead bulkhead;
    private final Json json;

    public AgentWorkflow(LlmClient llm, ToolRegistry tools, AgentBulkhead bulkhead, Json json) {
        this.llm = llm;
        this.tools = tools;
        this.bulkhead = bulkhead;
        this.json = json;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public Class<AgentInput> inputType() {
        return AgentInput.class;
    }

    @Override
    public AgentResult run(WorkflowContext ctx, AgentInput in) {
        int maxSteps = in.maxSteps() != null ? in.maxSteps() : 12;
        Duration approvalTimeout = Duration.ofSeconds(in.approvalTimeoutSeconds() != null ? in.approvalTimeoutSeconds() : 3600);
        Integer maxTokens = in.maxTotalTokens();
        // End-to-end wall-clock budget (includes approval waiting time). Already-dispatched external calls cannot be
        // recalled, but no new LLM/tool call or retry is launched once deadlineAt is reached.
        Long deadlineAt = in.maxDurationSeconds() != null
                ? ctx.sideEffect("budget:start", Long.class, System::currentTimeMillis) + in.maxDurationSeconds() * 1000L
                : null;

        String userMessage = in.task() + (in.notifyEmail() != null && !in.notifyEmail().isBlank()
                ? "\nWhen done, email the report to " + in.notifyEmail() : "");

        List<ChatMessage> messages = new ArrayList<>(List.of(ChatMessage.system(SYSTEM_PROMPT), ChatMessage.user(userMessage)));
        List<ToolSpec> specs = tools.specs();
        int toolCalls = 0;
        int llmCalls = 0;
        long confirmedTokens = 0;
        int unknownUsageCalls = 0;
        int replayHits = 0;
        long replayedTokensEstimate = 0;

        for (int step = 1; step <= maxSteps; step++) {
            if (maxTokens != null && confirmedTokens >= maxTokens) {
                ctx.log("stopped: token budget reached (" + confirmedTokens + "/" + maxTokens + ")");
                return new AgentResult("Stopped after reaching the token budget (" + confirmedTokens + "/" + maxTokens + ")",
                        step - 1, llmCalls, toolCalls, confirmedTokens, unknownUsageCalls, replayHits,
                        replayedTokensEstimate, "token_budget_exceeded");
            }
            if (isDeadlineExceeded(ctx, "budget:llm:" + step, deadlineAt)) {
                ctx.log("stopped: time budget reached before LLM step " + step);
                return new AgentResult("Stopped after reaching the time budget (" + in.maxDurationSeconds() + "s)",
                        step - 1, llmCalls, toolCalls, confirmedTokens, unknownUsageCalls, replayHits,
                        replayedTokensEstimate, "time_budget_exceeded");
            }

            List<ChatMessage> snapshot = List.copyOf(messages);
            boolean wasReplaying = ctx.isReplaying();
            LlmResponse r;
            try {
                r = ctx.activity("llm", LlmResponse.class, LLM_RETRY, a ->
                        bulkhead.executeLlm(deadlineAt, () -> llm.chat(snapshot, specs, a.idempotencyKey())));
            } catch (ActivityFailedException e) {
                if (e.getMessage() != null && e.getMessage().endsWith("NonRetryableException: time_budget_exceeded")) {
                    ctx.log("stopped: time budget reached while acquiring LLM permit or retrying at step " + step);
                    return new AgentResult("Stopped after reaching the time budget (" + in.maxDurationSeconds() + "s)",
                            step - 1, llmCalls, toolCalls, confirmedTokens, unknownUsageCalls, replayHits,
                            replayedTokensEstimate, "time_budget_exceeded");
                }
                throw e;
            }
            llmCalls++;
            if (r.isUsageKnown()) {
                confirmedTokens += r.totalTokens();
            } else {
                unknownUsageCalls++;
            }
            if (wasReplaying) {
                replayHits++;
                if (r.isUsageKnown()) replayedTokensEstimate += r.totalTokens();
                bulkhead.recordReplayHit(r);
            } else {
                bulkhead.recordLiveUsage(r);
            }

            messages.add(ChatMessage.assistant(r.content(), r.toolCalls()));
            if (!r.hasToolCalls()) {
                ctx.log("final answer after " + step + " LLM calls (confirmedTokens=" + confirmedTokens
                        + ", unknownUsage=" + unknownUsageCalls + ", replayHits=" + replayHits + ")");
                return new AgentResult(r.content(), step, llmCalls, toolCalls, confirmedTokens, unknownUsageCalls,
                        replayHits, replayedTokensEstimate, "completed");
            }
            ctx.log("step " + step + ": model requested " + r.toolCalls().stream().map(ToolCall::name).toList());

            // 1. human-in-the-loop gate for side-effecting tools
            Map<String, String> notExecuted = new HashMap<>();
            for (ToolCall tc : r.toolCalls()) {
                Tool tool = tools.find(tc.name());
                if (tool == null) {
                    notExecuted.put(tc.id(), "ERROR: unknown tool '" + tc.name() + "'");
                } else if (tool.requiresApproval()) {
                    ctx.log("waiting for approval of " + tc.name() + " " + tc.arguments());
                    Optional<Approval> decision = ctx.awaitSignal("approval:" + tc.id(), Approval.class, approvalTimeout);
                    if (decision.isEmpty()) {
                        notExecuted.put(tc.id(), "NOT EXECUTED: no approval within " + approvalTimeout.toSeconds() + "s");
                    } else if (!decision.get().approved()) {
                        String why = decision.get().comment() == null ? "" : " (" + decision.get().comment() + ")";
                        notExecuted.put(tc.id(), "NOT EXECUTED: rejected by reviewer" + why);
                    } else {
                        ctx.log("approved: " + tc.name());
                    }
                }
            }

            // 2. re-check total time budget after approvals and before launching any new tool execution
            List<ToolCall> runnable = r.toolCalls().stream().filter(tc -> !notExecuted.containsKey(tc.id())).toList();
            if (!runnable.isEmpty() && isDeadlineExceeded(ctx, "budget:tool:" + step, deadlineAt)) {
                ctx.log("stopped: time budget reached before executing tool(s) at step " + step);
                return new AgentResult("Stopped after reaching the time budget (" + in.maxDurationSeconds() + "s)",
                        step, llmCalls, toolCalls, confirmedTokens, unknownUsageCalls, replayHits,
                        replayedTokensEstimate, "time_budget_exceeded");
            }

            // 3. run the remaining tool calls concurrently under the dedicated tool bulkhead
            List<ActivityFunction<String>> calls = new ArrayList<>();
            for (ToolCall tc : runnable) {
                Tool tool = tools.find(tc.name());
                calls.add(a -> bulkhead.executeTool(deadlineAt, () ->
                        tool.execute(parseArgs(tc), new ToolContext(ctx.runId(), a.idempotencyKey(), a.attempt()))));
            }
            List<ActivityOutcome<String>> outcomes = calls.isEmpty() ? List.of() : ctx.parallel("tool:" + step, String.class, TOOL_RETRY, calls);
            long expired = outcomes.stream()
                    .filter(o -> "NonRetryableException: time_budget_exceeded".equals(o.error())).count();
            toolCalls += runnable.size() - (int) expired;
            if (expired > 0) {
                ctx.log("stopped: time budget reached while waiting for tool permit or retrying at step " + step);
                return new AgentResult("Stopped after reaching the time budget (" + in.maxDurationSeconds() + "s)",
                        step, llmCalls, toolCalls, confirmedTokens, unknownUsageCalls, replayHits,
                        replayedTokensEstimate, "time_budget_exceeded");
            }

            Map<String, String> results = new HashMap<>(notExecuted);
            for (int i = 0; i < runnable.size(); i++) {
                ActivityOutcome<String> o = outcomes.get(i);
                results.put(runnable.get(i).id(), o.isOk() ? o.value() : "ERROR: " + o.error());
            }
            for (ToolCall tc : r.toolCalls()) {
                messages.add(ChatMessage.tool(tc.id(), tc.name(), truncate(results.get(tc.id()), 8000)));
            }
        }
        ctx.log("stopped: step limit " + maxSteps + " reached");
        return new AgentResult("Stopped after reaching the step limit (" + maxSteps + ")", maxSteps, llmCalls, toolCalls,
                confirmedTokens, unknownUsageCalls, replayHits, replayedTokensEstimate, "step_limit_reached");
    }

    private static boolean isDeadlineExceeded(WorkflowContext ctx, String marker, Long deadlineAt) {
        if (deadlineAt == null) return false;
        return Boolean.TRUE.equals(ctx.sideEffect(marker, Boolean.class, () -> System.currentTimeMillis() >= deadlineAt));
    }

    private JsonNode parseArgs(ToolCall tc) {
        try {
            return json.tree(tc.arguments() == null || tc.arguments().isBlank() ? "{}" : tc.arguments());
        } catch (IllegalArgumentException e) {
            throw new NonRetryableException("invalid JSON arguments for " + tc.name() + ": " + tc.arguments());
        }
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "\n...[truncated]";
    }
}
