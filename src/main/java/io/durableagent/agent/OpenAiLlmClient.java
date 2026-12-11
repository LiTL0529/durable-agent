package io.durableagent.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.durableagent.engine.NonRetryableException;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Any OpenAI-compatible chat endpoint (RelayGate, DeepSeek, Qwen, vLLM ...), non-streaming, with tool calling. */
public class OpenAiLlmClient implements LlmClient {
    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final String baseUrl;
    private final String apiKey;
    private final String model;
    private final Duration timeout;

    public OpenAiLlmClient(String baseUrl, String apiKey, String model, Duration timeout) {
        if (baseUrl == null || model == null) throw new IllegalStateException("agent.llm.base-url and agent.llm.model are required");
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.apiKey = apiKey;
        this.model = model;
        this.timeout = timeout;
    }

    @Override
    public LlmResponse chat(List<ChatMessage> messages, List<ToolSpec> tools, String idempotencyKey) throws Exception {
        ObjectNode body = mapper.createObjectNode();
        body.put("model", model);
        ArrayNode msgs = body.putArray("messages");
        for (ChatMessage m : messages) {
            ObjectNode n = msgs.addObject();
            n.put("role", m.role());
            if (m.content() == null) n.putNull("content");
            else n.put("content", m.content());
            if (m.toolCallId() != null) n.put("tool_call_id", m.toolCallId());
            if (m.toolCalls() != null) {
                ArrayNode tcs = n.putArray("tool_calls");
                for (ToolCall tc : m.toolCalls()) {
                    ObjectNode t = tcs.addObject();
                    t.put("id", tc.id());
                    t.put("type", "function");
                    t.putObject("function").put("name", tc.name()).put("arguments", tc.arguments());
                }
            }
        }
        if (!tools.isEmpty()) {
            ArrayNode ts = body.putArray("tools");
            for (ToolSpec s : tools) {
                ObjectNode fn = ts.addObject().put("type", "function").putObject("function");
                fn.put("name", s.name());
                fn.put("description", s.description());
                fn.set("parameters", s.parameters());
            }
        }

        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseUrl + "/chat/completions"))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .header("X-Request-Id", idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
        if (apiKey != null && !apiKey.isBlank()) req.header("Authorization", "Bearer " + apiKey);

        HttpResponse<String> resp = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
        int status = resp.statusCode();
        if (status == 400 || status == 401 || status == 403 || status == 404 || status == 422) {
            throw new NonRetryableException("LLM request rejected (" + status + "): " + resp.body());
        }
        if (status / 100 != 2) throw new IOException("LLM call failed (" + status + "): " + resp.body());

        JsonNode root = mapper.readTree(resp.body());
        JsonNode msg = root.path("choices").path(0).path("message");
        List<ToolCall> calls = new ArrayList<>();
        for (JsonNode tc : msg.path("tool_calls")) {
            calls.add(new ToolCall(tc.path("id").asText(), tc.path("function").path("name").asText(),
                    tc.path("function").path("arguments").asText("{}")));
        }
        return new LlmResponse(msg.path("content").isTextual() ? msg.get("content").asText() : null, calls,
                root.path("choices").path(0).path("finish_reason").asText(null),
                root.path("usage").path("prompt_tokens").asInt(0), root.path("usage").path("completion_tokens").asInt(0));
    }
}
