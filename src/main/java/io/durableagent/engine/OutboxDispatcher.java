package io.durableagent.engine;

import io.durableagent.config.DurableProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;

/**
 * Delivers completion callbacks written by {@link WorkflowStore} in the same transaction as the run's final state.
 * At-least-once with exponential backoff; receivers de-duplicate on {@code runId}.
 */
public class OutboxDispatcher implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);

    private final WorkflowStore store;
    private final Clock clock;
    private final DurableProperties.Outbox cfg;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private volatile boolean running;
    private Thread thread;

    public OutboxDispatcher(WorkflowStore store, Clock clock, DurableProperties.Outbox cfg) {
        this.store = store;
        this.clock = clock;
        this.cfg = cfg;
    }

    void dispatchOnce() {
        long now = clock.millis();
        for (WorkflowStore.OutboxRow row : store.dueOutbox(now, 50)) {
            // claim for 30s: if this node dies mid-delivery another node retries after that
            if (!store.claimOutbox(row, now + 30_000)) continue;
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(row.url()))
                        .timeout(Duration.ofSeconds(5))
                        .header("Content-Type", "application/json")
                        .header("Idempotency-Key", row.runId())
                        .POST(HttpRequest.BodyPublishers.ofString(row.payload()))
                        .build();
                int status = http.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
                if (status / 100 != 2) throw new IllegalStateException("HTTP " + status);
                store.markDispatched(row.id());
            } catch (Exception e) {
                int attempts = row.attempts() + 1;
                if (attempts >= cfg.maxAttempts()) {
                    log.error("giving up callback for run {} after {} attempts: {}", row.runId(), attempts, e.toString());
                    store.rescheduleOutbox(row.id(), Long.MAX_VALUE);
                } else {
                    long backoff = Math.min(300_000, 1000L << attempts);
                    log.warn("callback for run {} failed ({}), retry in {}ms", row.runId(), e.toString(), backoff);
                    store.rescheduleOutbox(row.id(), clock.millis() + backoff);
                }
            }
        }
    }

    @Override
    public void start() {
        running = true;
        thread = Thread.ofPlatform().name("outbox").daemon(true).start(() -> {
            while (running) {
                try {
                    dispatchOnce();
                    Thread.sleep(cfg.pollInterval().toMillis());
                } catch (InterruptedException e) {
                    return;
                } catch (Exception e) {
                    log.warn("outbox poll failed: {}", e.toString());
                }
            }
        });
    }

    @Override
    public void stop() {
        running = false;
        if (thread != null) thread.interrupt();
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
