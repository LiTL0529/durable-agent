package io.durableagent.engine;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

@Component
public class EngineMetrics {
    private final MeterRegistry registry;
    private final ConcurrentHashMap<String, Counter> counters = new ConcurrentHashMap<>();
    private final Timer scheduleLatency;
    private final Timer activityDuration;

    public EngineMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.scheduleLatency = Timer.builder("durable.schedule.latency")
                .description("time from a run becoming runnable to a worker acquiring it")
                .publishPercentileHistogram().minimumExpectedValue(Duration.ofMillis(1)).maximumExpectedValue(Duration.ofMinutes(1))
                .register(registry);
        this.activityDuration = Timer.builder("durable.activity.duration")
                .publishPercentileHistogram().minimumExpectedValue(Duration.ofMillis(1)).maximumExpectedValue(Duration.ofMinutes(5))
                .register(registry);
    }

    public MeterRegistry registry() {
        return registry;
    }

    public void scheduled(long latencyMillis) {
        scheduleLatency.record(Math.max(0, latencyMillis), TimeUnit.MILLISECONDS);
    }

    public void activity(long nanos) {
        activityDuration.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void step(EventType type) {
        counter("durable.steps", "type", type.name()).increment();
    }

    public void replayed(int events) {
        counter("durable.replayed.events").increment(events);
    }

    public void recovered() {
        counter("durable.recoveries").increment();
    }

    public void leaseLost() {
        counter("durable.lease.lost").increment();
    }

    public void finished(String status) {
        counter("durable.runs.finished", "status", status).increment();
    }

    public void activityExecuted(String name) {
        counter("durable.activity.executions", "name", name).increment();
    }

    private Counter counter(String name, String... tags) {
        return counters.computeIfAbsent(name + String.join("|", tags), k -> Counter.builder(name).tags(tags).register(registry));
    }
}
