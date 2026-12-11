package io.durableagent.agent;

import com.fasterxml.jackson.databind.JsonNode;

public interface Tool {
    ToolSpec spec();

    /** Tools with external side effects (sending mail, paying, deleting) wait for a human approval signal. */
    default boolean requiresApproval() {
        return false;
    }

    String execute(JsonNode args, ToolContext ctx) throws Exception;
}
