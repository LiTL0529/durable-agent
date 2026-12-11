package io.durableagent.agent;

/**
 * @param task                   what to research
 * @param notifyEmail            if set, the agent emails the report there (a side effect that needs human approval)
 * @param maxSteps               upper bound on LLM round trips
 * @param approvalTimeoutSeconds how long to wait for a human before giving up on a gated tool call
 */
public record AgentInput(String task, String notifyEmail, Integer maxSteps, Long approvalTimeoutSeconds) {
}
