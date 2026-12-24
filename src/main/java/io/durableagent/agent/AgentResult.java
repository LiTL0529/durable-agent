package io.durableagent.agent;

public record AgentResult(String answer, int steps, int llmCalls, int toolCalls,
                          long confirmedTokens, int unknownUsageCalls, int replayHits,
                          long replayedTokensEstimate, String stopReason) {

    public AgentResult(String answer, int steps, int llmCalls, int toolCalls) {
        this(answer, steps, llmCalls, toolCalls, 0, 0, 0, 0, "completed");
    }
}
