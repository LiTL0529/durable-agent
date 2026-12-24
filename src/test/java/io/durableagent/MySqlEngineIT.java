package io.durableagent;

import io.durableagent.engine.EventType;
import io.durableagent.engine.HistoryEvent;
import io.durableagent.engine.Lease;
import io.durableagent.engine.LeaseLostException;
import io.durableagent.engine.RunStatus;
import io.durableagent.engine.WorkflowStore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.testcontainers.containers.MySQLContainer;

import java.time.Clock;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

/** Run with mvn -Pmysql-it verify. Requires Docker, no existing database or credentials. */
class MySqlEngineIT {
    private static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.4");
    private static WorkflowStore store;

    @BeforeAll
    static void startDatabase() {
        MYSQL.start();
        var ds = new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
        new ResourceDatabasePopulator(new ClassPathResource("schema-mysql.sql")).execute(ds);
        store = new WorkflowStore(new JdbcTemplate(ds), new DataSourceTransactionManager(ds), Clock.systemUTC());
        assertThat(store.jdbc().queryForObject("SELECT VERSION()", String.class)).startsWith("8.4.");
    }

    @AfterAll
    static void stopDatabase() {
        MYSQL.stop();
    }

    private Lease acquire(String id) {
        return store.tryAcquire(new WorkflowStore.Candidate(id, 0, RunStatus.RUNNABLE, 0),
                "first", 60_000).orElseThrow();
    }

    @Test
    void recoveredLeaseFencesOldWritesAndPreservesHistory() {
        String id = store.createRun("bench", "{}", null);
        Lease first = acquire(id);
        store.append(first, 0, EventType.ACTIVITY_COMPLETED, "step", "0");
        store.jdbc().update("UPDATE workflow_run SET lease_expires_at=0 WHERE id=?", id);
        var expired = new WorkflowStore.Candidate(id, first.version(), RunStatus.RUNNING, 0);
        Lease next = store.tryAcquire(expired, "second", 60_000).orElseThrow();

        assertThat(next.version()).isGreaterThan(first.version());
        assertThatThrownBy(() -> store.append(first, 1, EventType.ACTIVITY_COMPLETED, "step", "99"))
                .isInstanceOf(LeaseLostException.class);
        assertThatThrownBy(() -> store.complete(first, "99")).isInstanceOf(LeaseLostException.class);
        store.append(next, 1, EventType.ACTIVITY_COMPLETED, "step", "1");
        store.complete(next, "1");
        assertThat(store.history(id)).extracting(HistoryEvent::payload).containsExactly("0", "1");
        assertThat(store.find(id).orElseThrow().output()).isEqualTo("1");
    }

    @Test
    void signalAndSuspendCannotLeaveAnUnconsumedSignalAsleep() throws Exception {
        String id = store.createRun("bench", "{}", null);
        Lease first = acquire(id);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var signal = pool.submit(() -> {
                start.await();
                return store.signal(id, "answer", "42");
            });
            var suspend = pool.submit(() -> {
                start.await();
                store.suspend(first, null, "answer");
                return null;
            });
            start.countDown();
            assertThat(signal.get(15, TimeUnit.SECONDS)).isTrue();
            suspend.get(15, TimeUnit.SECONDS);
        }

        var run = store.find(id).orElseThrow();
        assertThat(run.status()).isEqualTo(RunStatus.RUNNABLE);
        var candidate = new WorkflowStore.Candidate(id, run.leaseVersion(), run.status(), run.queuedAt());
        Lease resumed = store.tryAcquire(candidate, "second", 60_000).orElseThrow();
        assertThat(store.consumeSignal(resumed, 0, "answer")).contains("42");
        assertThat(store.consumeSignal(resumed, 1, "answer")).isEmpty();
        store.complete(resumed, "42");
    }

    @Test
    void completingTwiceEnqueuesOnlyOneCallback() {
        String id = store.createRun("bench", "{}", "https://example.invalid/done");
        Lease lease = acquire(id);
        store.complete(lease, "0");
        assertThatThrownBy(() -> store.complete(lease, "0")).isInstanceOf(LeaseLostException.class);
        assertThat(store.jdbc().queryForObject("SELECT COUNT(*) FROM outbox WHERE run_id=?", Long.class, id))
                .isOne();
        assertThat(store.events(id, 0, 20)).filteredOn(e -> e.type() == EventType.RUN_COMPLETED).hasSize(1);
    }
}
