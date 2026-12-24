package io.durableagent.agent;

/**
 * @param task                   what to research
 * @param notifyEmail            if set, the agent emails the report there (a side effect that needs human approval)
 * @param maxSteps               upper bound on LLM round trips
 * @param approvalTimeoutSeconds how long to wait for a human before giving up on a gated tool call
 * @param maxTotalTokens         optional per-run confirmed token budget; checked before the next LLM step
 * @param maxDurationSeconds     optional per-run wall-clock time budget checked deterministically before each step
 */
public record AgentInput(String task, String notifyEmail, Integer maxSteps, Long approvalTimeoutSeconds,
                         Integer maxTotalTokens, Long maxDurationSeconds) {

    public AgentInput {
        if (maxDurationSeconds != null && (maxDurationSeconds <= 0 || maxDurationSeconds > Integer.MAX_VALUE)) {
            throw new IllegalArgumentException("maxDurationSeconds must be between 1 and 2147483647");
        }
        if (maxTotalTokens != null && maxTotalTokens <= 0) {
            throw new IllegalArgumentException("maxTotalTokens must be positive");
        }
    }

    public AgentInput(String task, String notifyEmail, Integer maxSteps, Long approvalTimeoutSeconds) {
        this(task, notifyEmail, maxSteps, approvalTimeoutSeconds, null, null);
    }
}
