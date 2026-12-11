package io.durableagent.config;

import io.durableagent.agent.LlmClient;
import io.durableagent.agent.OpenAiLlmClient;
import io.durableagent.agent.ScriptedResearchLlm;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AgentConfig {
    @Bean
    public LlmClient llmClient(AgentProperties props) {
        AgentProperties.Llm l = props.llm();
        if ("openai".equalsIgnoreCase(l.provider())) {
            return new OpenAiLlmClient(l.baseUrl(), l.apiKey(), l.model(), l.timeout());
        }
        return new ScriptedResearchLlm(l.latency());
    }
}
