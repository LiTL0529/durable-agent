package io.durableagent.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * An offline stand-in for a real model, playing a fixed research policy:
 * search -> fetch the top sources in parallel -> write a report -> (optionally) email it -> answer.
 * <p>
 * It decides purely from the conversation so far, like a real model would, which makes it a faithful way to
 * exercise the runtime (parallel tool calls, a gated side effect, crash/replay) without API keys or cost.
 */
public class ScriptedResearchLlm implements LlmClient {
    private static final Pattern EMAIL = Pattern.compile("email the report to (\\S+@[^\\s,，。]+)", Pattern.CASE_INSENSITIVE);

    private final ObjectMapper mapper = new ObjectMapper();
    private final Duration latency;

    public ScriptedResearchLlm(Duration latency) {
        this.latency = latency;
    }

    @Override
    public LlmResponse chat(List<ChatMessage> messages, List<ToolSpec> tools, String idempotencyKey) throws Exception {
        Thread.sleep(latency.toMillis());

        Map<String, String> toolOfCall = new HashMap<>();
        Map<String, List<String>> results = new LinkedHashMap<>();
        String task = "";
        int round = 0;
        for (ChatMessage m : messages) {
            switch (m.role()) {
                case "user" -> {
                    if (task.isEmpty()) task = m.content();
                }
                case "assistant" -> {
                    round++;
                    if (m.toolCalls() != null) m.toolCalls().forEach(tc -> toolOfCall.put(tc.id(), tc.name()));
                }
                case "tool" -> results.computeIfAbsent(toolOfCall.getOrDefault(m.toolCallId(), "?"), k -> new ArrayList<>()).add(m.content());
                default -> {
                }
            }
        }
        Matcher em = EMAIL.matcher(task);
        String email = em.find() ? em.group(1) : null;
        String topic = task.split("\n")[0];
        int promptTokens = messages.stream().mapToInt(m -> m.content() == null ? 0 : m.content().length() / 3).sum();

        if (!results.containsKey("web_search")) {
            return call(round, promptTokens, new String[]{"web_search", json("query", topic)});
        }
        if (!results.containsKey("fetch_page")) {
            List<String[]> calls = new ArrayList<>();
            JsonNode hits = mapper.readTree(results.get("web_search").get(0));
            for (JsonNode h : hits) {
                if (calls.size() == 3) break;
                calls.add(new String[]{"fetch_page", json("url", h.path("url").asText())});
            }
            if (calls.isEmpty()) return answer(promptTokens, "I could not find any sources about: " + topic);
            return call(round, promptTokens, calls.toArray(new String[0][]));
        }
        if (!results.containsKey("write_report")) {
            return call(round, promptTokens, new String[]{"write_report", report(topic, results.get("fetch_page"))});
        }
        String reportPath = results.get("write_report").get(0);
        if (email != null && !results.containsKey("send_email")) {
            ObjectNode args = mapper.createObjectNode();
            args.put("to", email);
            args.put("subject", "Research report: " + abbreviate(topic, 60));
            args.put("body", "Hi,\n\nthe research report on \"" + topic + "\" is ready: " + reportPath + "\n\n-- research agent");
            return call(round, promptTokens, new String[]{"send_email", mapper.writeValueAsString(args)});
        }
        String emailNote = "";
        if (email != null) {
            String r = results.get("send_email").get(0);
            emailNote = r.startsWith("NOT EXECUTED") ? " The email to " + email + " was not sent (" + r + ")." : " It was emailed to " + email + ".";
        }
        return answer(promptTokens, "Research on \"" + topic + "\" is complete: I read " + results.get("fetch_page").size()
                + " sources and wrote the report to " + reportPath + "." + emailNote);
    }

    private String report(String topic, List<String> pages) throws Exception {
        StringBuilder sb = new StringBuilder("# Research: ").append(topic).append("\n\n## Key points\n\n");
        StringBuilder sources = new StringBuilder("\n## Sources\n\n");
        for (String p : pages) {
            if (p.startsWith("ERROR")) continue;
            JsonNode page = mapper.readTree(p);
            String content = page.path("content").asText();
            String firstSentence = content.split("(?<=[。.!?！？])", 2)[0];
            sb.append("- **").append(page.path("title").asText()).append("**: ").append(firstSentence.trim()).append('\n');
            sources.append("- [").append(page.path("title").asText()).append("](").append(page.path("url").asText()).append(")\n");
        }
        ObjectNode args = mapper.createObjectNode();
        args.put("title", "Research: " + abbreviate(topic, 80));
        args.put("content", sb.append(sources).toString());
        return mapper.writeValueAsString(args);
    }

    private LlmResponse call(int round, int promptTokens, String[]... calls) {
        List<ToolCall> tcs = new ArrayList<>();
        for (int i = 0; i < calls.length; i++) tcs.add(new ToolCall("call_" + round + "_" + i, calls[i][0], calls[i][1]));
        return new LlmResponse(null, tcs, "tool_calls", promptTokens, 20 * tcs.size());
    }

    private static LlmResponse answer(int promptTokens, String text) {
        return new LlmResponse(text, List.of(), "stop", promptTokens, text.length() / 3);
    }

    private String json(String key, String value) {
        return mapper.createObjectNode().put(key, value).toString();
    }

    private static String abbreviate(String s, int max) {
        return s.length() <= max ? s : s.substring(0, max) + "...";
    }
}
