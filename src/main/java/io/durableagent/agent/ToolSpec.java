package io.durableagent.agent;

import com.fasterxml.jackson.databind.JsonNode;

/** @param parameters JSON Schema of the arguments object */
public record ToolSpec(String name, String description, JsonNode parameters) {
}
