package io.durableagent.agent;

import java.util.List;

public interface LlmClient {
    /**
     * @param idempotencyKey stable per agent step; sent upstream as X-Request-Id so a retried call can be correlated
     *                       (and de-duplicated by a gateway that supports it)
     */
    LlmResponse chat(List<ChatMessage> messages, List<ToolSpec> tools, String idempotencyKey) throws Exception;
}
