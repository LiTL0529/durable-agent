package io.durableagent.agent;

import org.springframework.beans.factory.annotation.Value;
import io.durableagent.engine.NonRetryableException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Node-local bulkhead isolating LLM calls from tool calls so slow tools cannot starve model inference
 * (and vice versa). Distinct from global upstream rate quotas enforced by model gateways.
 */
@Component
public class AgentBulkhead {
    @FunctionalInterface
    public interface CheckedSupplier<T> {
        T get() throws Exception;
    }

    private final Semaphore llmPermits;
    private final Semaphore toolPermits;
    private final long llmAcquireTimeoutMs;
    private final long toolAcquireTimeoutMs;
    private final AtomicInteger llmInflight = new AtomicInteger();
    private final AtomicInteger toolInflight = new AtomicInteger();

    private final Counter llmAttempts;
    private final Counter llmReplayHits;
    private final Counter llmConfirmedTokens;
    private final Counter llmUnknownUsage;
    private final Counter llmReplayedTokensEstimate;
    private final Counter llmQuotaRejected;
    private final Counter toolQuotaRejected;

    public AgentBulkhead(@Value("${agent.llm.max-concurrent:16}") int llmLimit,
                         @Value("${agent.tools.max-concurrent:32}") int toolLimit,
                         @Value("${agent.llm.acquire-timeout-ms:10000}") long llmWaitMs,
                         @Value("${agent.tools.acquire-timeout-ms:10000}") long toolWaitMs,
                         MeterRegistry registry) {
        if (llmLimit <= 0 || toolLimit <= 0 || llmWaitMs < 0 || toolWaitMs < 0) {
            throw new IllegalArgumentException("Invalid agent concurrency or acquire timeout");
        }
        this.llmPermits = new Semaphore(llmLimit, true);
        this.toolPermits = new Semaphore(toolLimit, true);
        this.llmAcquireTimeoutMs = llmWaitMs;
        this.toolAcquireTimeoutMs = toolWaitMs;

        Gauge.builder("durable.agent.llm.inflight", llmInflight, AtomicInteger::get).register(registry);
        Gauge.builder("durable.agent.tool.inflight", toolInflight, AtomicInteger::get).register(registry);
        this.llmAttempts = Counter.builder("durable.agent.llm.attempts").register(registry);
        this.llmReplayHits = Counter.builder("durable.agent.llm.replay.hits").register(registry);
        this.llmConfirmedTokens = Counter.builder("durable.agent.llm.tokens.confirmed").register(registry);
        this.llmUnknownUsage = Counter.builder("durable.agent.llm.usage.unknown").register(registry);
        this.llmReplayedTokensEstimate = Counter.builder("durable.agent.llm.tokens.replayed_estimate").register(registry);
        this.llmQuotaRejected = Counter.builder("durable.agent.llm.quota.rejected").register(registry);
        this.toolQuotaRejected = Counter.builder("durable.agent.tool.quota.rejected").register(registry);
    }

    public <T> T executeLlm(CheckedSupplier<T> call) throws Exception {
        return executeLlm(null, call);
    }

    /**
     * Acquires an LLM permit while honoring an optional absolute {@code deadlineAt} (epoch ms).
     * Re-checks remaining budget BEFORE acquiring, AFTER acquiring, and never invokes {@code call} once expired.
     */
    public <T> T executeLlm(Long deadlineAt, CheckedSupplier<T> call) throws Exception {
        long waitMs = remainingAcquireMillis(deadlineAt, llmAcquireTimeoutMs);
        if (!llmPermits.tryAcquire(waitMs, TimeUnit.MILLISECONDS)) {
            if (deadlineAt != null && System.currentTimeMillis() >= deadlineAt) {
                throw new NonRetryableException("time_budget_exceeded");
            }
            llmQuotaRejected.increment();
            throw new IllegalStateException("llm permit wait timed out");
        }
        try {
            if (deadlineAt != null && System.currentTimeMillis() >= deadlineAt) {
                throw new NonRetryableException("time_budget_exceeded");
            }
            llmInflight.incrementAndGet();
            llmAttempts.increment();
            try {
                return call.get();
            } finally {
                llmInflight.decrementAndGet();
            }
        } finally {
            llmPermits.release();
        }
    }

    public <T> T executeTool(CheckedSupplier<T> call) throws Exception {
        return executeTool(null, call);
    }

    /**
     * Acquires a tool permit while honoring an optional absolute {@code deadlineAt} (epoch ms).
     * Never starts a new external tool call if the budget expired while waiting for the permit.
     */
    public <T> T executeTool(Long deadlineAt, CheckedSupplier<T> call) throws Exception {
        long waitMs = remainingAcquireMillis(deadlineAt, toolAcquireTimeoutMs);
        if (!toolPermits.tryAcquire(waitMs, TimeUnit.MILLISECONDS)) {
            if (deadlineAt != null && System.currentTimeMillis() >= deadlineAt) {
                throw new NonRetryableException("time_budget_exceeded");
            }
            toolQuotaRejected.increment();
            throw new IllegalStateException("tool permit wait timed out");
        }
        try {
            if (deadlineAt != null && System.currentTimeMillis() >= deadlineAt) {
                throw new NonRetryableException("time_budget_exceeded");
            }
            toolInflight.incrementAndGet();
            try {
                return call.get();
            } finally {
                toolInflight.decrementAndGet();
            }
        } finally {
            toolPermits.release();
        }
    }

    private static long remainingAcquireMillis(Long deadlineAt, long defaultTimeoutMs) {
        if (deadlineAt == null) return defaultTimeoutMs;
        long remaining = deadlineAt - System.currentTimeMillis();
        if (remaining <= 0) {
            throw new NonRetryableException("time_budget_exceeded");
        }
        return Math.min(defaultTimeoutMs, remaining);
    }

    public void recordLiveUsage(LlmResponse resp) {
        if (resp.isUsageKnown()) {
            llmConfirmedTokens.increment(resp.totalTokens());
        } else {
            llmUnknownUsage.increment();
        }
    }

    public void recordReplayHit(LlmResponse resp) {
        llmReplayHits.increment();
        if (resp.isUsageKnown() && resp.totalTokens() > 0) {
            llmReplayedTokensEstimate.increment(resp.totalTokens());
        }
    }

    public int llmInflight() {
        return llmInflight.get();
    }

    public int toolInflight() {
        return toolInflight.get();
    }

    public int availableLlmPermits() {
        return llmPermits.availablePermits();
    }

    public int availableToolPermits() {
        return toolPermits.availablePermits();
    }

    public double totalLlmAttempts() {
        return llmAttempts.count();
    }

    public double totalReplayHits() {
        return llmReplayHits.count();
    }
}
