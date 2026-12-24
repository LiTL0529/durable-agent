package io.durableagent.engine;

import io.durableagent.EngineTestSupport;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class SkipLockedClaimTest extends EngineTestSupport {
    private static final String TYPE = "skip-locked-test";

    @Test
    void lockedCandidateIsSkippedUntilReleased() throws Exception {
        String locked = store.createRun(TYPE, "{}", null);
        String other = store.createRun(TYPE, "{}", null);
        store.jdbc().update("UPDATE workflow_run SET queued_at=0 WHERE id=?", locked);
        try (Connection conn = store.jdbc().getDataSource().getConnection()) {
            conn.setAutoCommit(false);
            try (var lock = conn.prepareStatement("SELECT id FROM workflow_run WHERE id=? FOR UPDATE")) {
                lock.setString(1, locked);
                try (var rs = lock.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    Lease next = claim(0);
                    assertThat(next.runId()).isEqualTo(other);
                    store.complete(next, "0");
                }
            } finally {
                conn.rollback();
            }
        }
        Lease first = claim(0);
        assertThat(first.runId()).isEqualTo(locked);
        store.complete(first, "0");
    }

    @Test
    void rotationIncludesDueAndExpiredRunsAndExcludesActiveIds() {
        String due = store.createRun(TYPE, "{}", null);
        Lease timer = claim(0);
        store.suspend(timer, 0L, null);
        String expired = store.createRun(TYPE, "{}", null);
        Lease old = claim(0);
        store.jdbc().update("UPDATE workflow_run SET lease_expires_at=0 WHERE id=?", expired);
        String ready = store.createRun(TYPE, "{}", null);
        assertThat(store.claimNext("new", 60_000, 0, Set.of(ready, expired, due), Set.of(TYPE))).isEmpty();
        Lease woken = claim(1);
        Lease recovered = claim(2);
        assertThat(woken.runId()).isEqualTo(due);
        assertThat(recovered.runId()).isEqualTo(expired);
        assertThat(recovered.recovered()).isTrue();
        assertThat(recovered.version()).isGreaterThan(old.version());
        store.complete(woken, "0");
        store.complete(recovered, "0");
        store.complete(claim(0), "0");
    }

    private Lease claim(int offset) {
        return store.claimNext("test-worker", 60_000, offset, Set.of(), Set.of(TYPE)).orElseThrow();
    }
}
