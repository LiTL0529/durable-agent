package io.durableagent.agent;

import java.util.List;

public record LlmResponse(String content, List<ToolCall> toolCalls, String finishReason, int promptTokens, int completionTokens) {
    public boolean hasToolCalls() {
        return toolCalls != null && !toolCalls.isEmpty();
    }
}
