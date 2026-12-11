package io.durableagent.agent;

/** Payload of an {@code approval:<toolCallId>} signal. */
public record Approval(boolean approved, String comment) {
}
