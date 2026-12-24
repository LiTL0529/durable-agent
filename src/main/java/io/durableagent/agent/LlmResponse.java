package io.durableagent.agent;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.util.List;

public record LlmResponse(String content, List<ToolCall> toolCalls, String finishReason,
                          int promptTokens, int completionTokens, Boolean usageKnown) {

    public LlmResponse(String content, List<ToolCall> toolCalls, String finishReason, int promptTokens, int completionTokens) {
        this(content, toolCalls, finishReason, promptTokens, completionTokens,
                (promptTokens > 0 || completionTokens > 0));
    }

    public boolean hasToolCalls() {
        return toolCalls != null && !toolCalls.isEmpty();
    }

    @JsonIgnore
    public boolean isUsageKnown() {
        if (usageKnown != null) return usageKnown;
        return promptTokens > 0 || completionTokens > 0;
    }

    @JsonIgnore
    public long totalTokens() {
        return Math.max(0L, promptTokens) + Math.max(0, completionTokens);
    }
}
