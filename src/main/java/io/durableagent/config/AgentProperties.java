package io.durableagent.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties(prefix = "agent")
public record AgentProperties(@DefaultValue Llm llm, @DefaultValue Tools tools, @DefaultValue("./data") String dataDir) {

    /**
     * @param provider {@code scripted} (offline, deterministic demo model) or {@code openai} (any OpenAI-compatible
     *                 endpoint - e.g. RelayGate, DeepSeek, Qwen)
     * @param latency  artificial think time of the scripted model, so there is time to kill a worker mid-run
     */
    public record Llm(@DefaultValue("scripted") String provider,
                      @DefaultValue("1500ms") Duration latency,
                      String baseUrl,
                      String apiKey,
                      String model,
                      @DefaultValue("120s") Duration timeout) {
    }

    /** @param latency artificial tool latency for demos */
    public record Tools(@DefaultValue("800ms") Duration latency,
                        @DefaultValue("false") boolean allowInternet) {
    }
}
