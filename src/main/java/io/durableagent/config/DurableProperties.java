package io.durableagent.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties(prefix = "durable")
public record DurableProperties(@DefaultValue Worker worker, @DefaultValue Outbox outbox) {

    /**
     * @param id                   worker identity used as lease owner (default: hostname-pid)
     * @param maxConcurrentRuns    runs executing at once on this node
     * @param pollInterval         how often to look for runnable runs when nothing wakes the poller earlier
     * @param leaseTtl             how long a lease lives without a heartbeat; also the worst-case failover delay
     * @param heartbeatInterval    lease renewal period (well below leaseTtl)
     * @param claimStrategy        CAS by default; SKIP_LOCKED requires a database with locking reads (MySQL 8+)
     * @param inlineSleepThreshold timers shorter than this are waited in place instead of suspending the run
     */
    public record Worker(@DefaultValue("true") boolean enabled,
                         String id,
                         @DefaultValue("200") int maxConcurrentRuns,
                         @DefaultValue("200ms") Duration pollInterval,
                         @DefaultValue("10s") Duration leaseTtl,
                         @DefaultValue("3s") Duration heartbeatInterval,
                         @DefaultValue("1s") Duration inlineSleepThreshold,
                         @DefaultValue("CAS") ClaimStrategy claimStrategy) {
        @ConstructorBinding
        public Worker {
        }

        public Worker(boolean enabled, String id, int maxConcurrentRuns, Duration pollInterval, Duration leaseTtl,
                      Duration heartbeatInterval, Duration inlineSleepThreshold) {
            this(enabled, id, maxConcurrentRuns, pollInterval, leaseTtl, heartbeatInterval, inlineSleepThreshold,
                    ClaimStrategy.CAS);
        }
    }

    public enum ClaimStrategy {
        CAS, SKIP_LOCKED
    }

    public record Outbox(@DefaultValue("true") boolean enabled,
                         @DefaultValue("1s") Duration pollInterval,
                         @DefaultValue("8") int maxAttempts) {
    }
}
