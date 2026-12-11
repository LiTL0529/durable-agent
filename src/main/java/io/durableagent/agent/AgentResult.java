package io.durableagent.agent;

public record AgentResult(String answer, int steps, int llmCalls, int toolCalls) {
}
