package io.durableagent.config;

import io.durableagent.engine.EngineMetrics;
import io.durableagent.engine.Json;
import io.durableagent.engine.OutboxDispatcher;
import io.durableagent.engine.WorkflowRegistry;
import io.durableagent.engine.WorkflowStore;
import io.durableagent.engine.WorkflowWorker;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.time.Clock;

@Configuration
public class EngineConfig {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    @ConditionalOnProperty(prefix = "durable.worker", name = "enabled", havingValue = "true", matchIfMissing = true)
    public WorkflowWorker workflowWorker(WorkflowStore store, WorkflowRegistry registry, Json json, EngineMetrics metrics,
                                         Clock clock, DurableProperties props) {
        String id = props.worker().id();
        if (id == null || id.isBlank()) id = defaultWorkerId();
        return new WorkflowWorker(id, store, registry, json, metrics, clock, props.worker());
    }

    @Bean
    @ConditionalOnProperty(prefix = "durable.outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
    public OutboxDispatcher outboxDispatcher(WorkflowStore store, Clock clock, DurableProperties props) {
        return new OutboxDispatcher(store, clock, props.outbox());
    }

    static String defaultWorkerId() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "worker";
        }
        return host + "-" + ManagementFactory.getRuntimeMXBean().getPid();
    }
}
