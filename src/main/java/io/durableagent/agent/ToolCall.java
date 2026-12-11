package io.durableagent.agent;

/** @param arguments JSON object as a string, exactly as the model produced it */
public record ToolCall(String id, String name, String arguments) {
}
