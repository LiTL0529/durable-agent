package io.durableagent.agent;

import com.fasterxml.jackson.databind.JsonNode;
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
 * Every LLM call and every tool call is an activity, so after a crash the agent resumes at the exact step it was
 * on: finished LLM calls are not paid for twice, finished tool calls are not repeated, and a tool call that was in
 * flight is re-executed with the same idempotency key. Side-effecting tools pause the run until a human approves.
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
    private final Json json;

    public AgentWorkflow(LlmClient llm, ToolRegistry tools, Json json) {
        this.llm = llm;
        this.tools = tools;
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
        String userMessage = in.task() + (in.notifyEmail() != null && !in.notifyEmail().isBlank()
                ? "\nWhen done, email the report to " + in.notifyEmail() : "");

        List<ChatMessage> messages = new ArrayList<>(List.of(ChatMessage.system(SYSTEM_PROMPT), ChatMessage.user(userMessage)));
        List<ToolSpec> specs = tools.specs();
        int toolCalls = 0;

        for (int step = 1; step <= maxSteps; step++) {
            List<ChatMessage> snapshot = List.copyOf(messages);
            LlmResponse r = ctx.activity("llm", LlmResponse.class, LLM_RETRY, a -> llm.chat(snapshot, specs, a.idempotencyKey()));
            messages.add(ChatMessage.assistant(r.content(), r.toolCalls()));
            if (!r.hasToolCalls()) {
                ctx.log("final answer after " + step + " LLM calls");
                return new AgentResult(r.content(), step, step, toolCalls);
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

            // 2. run the remaining tool calls concurrently, each as its own durable activity
            List<ToolCall> runnable = r.toolCalls().stream().filter(tc -> !notExecuted.containsKey(tc.id())).toList();
            List<ActivityFunction<String>> calls = new ArrayList<>();
            for (ToolCall tc : runnable) {
                Tool tool = tools.find(tc.name());
                calls.add(a -> tool.execute(parseArgs(tc), new ToolContext(ctx.runId(), a.idempotencyKey(), a.attempt())));
            }
            List<ActivityOutcome<String>> outcomes = calls.isEmpty() ? List.of() : ctx.parallel("tool:" + step, String.class, TOOL_RETRY, calls);
            toolCalls += runnable.size();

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
        return new AgentResult("Stopped after reaching the step limit (" + maxSteps + ")", maxSteps, maxSteps, toolCalls);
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
