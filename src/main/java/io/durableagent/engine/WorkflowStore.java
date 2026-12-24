package io.durableagent.engine;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * All persistent state of the engine, in plain SQL (MySQL in production, H2 for local runs and tests).
 * <p>
 * The invariant every write path keeps: <b>a change made on behalf of a lease is applied only if the run row still
 * carries that lease's version</b> ({@link #fence}). The fencing UPDATE also takes the row lock, which serialises
 * the owner's writes with takeovers, signals and cancellations on the same run.
 */
@Repository
public class WorkflowStore {
    private static final String RUN_COLUMNS = """
            id, workflow_type, status, input, output, error, lease_owner, lease_version, lease_expires_at, wake_at,
            waiting_signal, cancel_requested, callback_url, executions, queued_at, created_at, updated_at""";

    private static final RowMapper<WorkflowRun> RUN = (rs, i) -> new WorkflowRun(
            rs.getString("id"), rs.getString("workflow_type"), RunStatus.valueOf(rs.getString("status")),
            rs.getString("input"), rs.getString("output"), rs.getString("error"), rs.getString("lease_owner"),
            rs.getLong("lease_version"), (Long) rs.getObject("lease_expires_at", Long.class),
            (Long) rs.getObject("wake_at", Long.class), rs.getString("waiting_signal"), rs.getBoolean("cancel_requested"),
            rs.getString("callback_url"), rs.getInt("executions"), rs.getLong("queued_at"), rs.getLong("created_at"),
            rs.getLong("updated_at"));

    private static final RowMapper<HistoryEvent> EVENT = (rs, i) -> new HistoryEvent(
            rs.getLong("id"), rs.getString("run_id"), (Integer) rs.getObject("seq", Integer.class),
            EventType.valueOf(rs.getString("event_type")), rs.getString("name"), rs.getString("payload"),
            rs.getString("worker_id"), rs.getLong("created_at"));

    public record Candidate(String id, long leaseVersion, RunStatus status, long queuedAt) {
    }

    public record Heartbeat(boolean ownsLease, boolean cancelRequested) {
    }

    public record OutboxRow(long id, String runId, String url, String payload, int attempts, long nextAttemptAt) {
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final Clock clock;

    public WorkflowStore(JdbcTemplate jdbc, PlatformTransactionManager txManager, Clock clock) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(txManager);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.clock = clock;
    }

    // ------------------------------------------------------------------------------------------------ runs

    public String createRun(String type, String input, String callbackUrl) {
        String id = UUID.randomUUID().toString();
        long now = clock.millis();
        tx.executeWithoutResult(s -> {
            jdbc.update("INSERT INTO workflow_run (" + RUN_COLUMNS + ") VALUES (?,?,?,?,NULL,NULL,NULL,0,NULL,NULL,NULL,FALSE,?,0,?,?,?)",
                    id, type, RunStatus.RUNNABLE.name(), input, callbackUrl, now, now, now);
            insertEvent(id, null, EventType.RUN_CREATED, type, null, null, null, now);
        });
        return id;
    }

    public Optional<WorkflowRun> find(String id) {
        return jdbc.query("SELECT " + RUN_COLUMNS + " FROM workflow_run WHERE id = ?", RUN, id).stream().findFirst();
    }

    public List<WorkflowRun> list(RunStatus status, int limit) {
        if (status == null) {
            return jdbc.query("SELECT " + RUN_COLUMNS + " FROM workflow_run ORDER BY created_at DESC LIMIT ?", RUN, limit);
        }
        return jdbc.query("SELECT " + RUN_COLUMNS + " FROM workflow_run WHERE status = ? ORDER BY created_at DESC LIMIT ?",
                RUN, status.name(), limit);
    }

    /** The replay history: only events with a seq, in seq order. */
    public List<HistoryEvent> history(String runId) {
        return jdbc.query("SELECT * FROM workflow_event WHERE run_id = ? AND seq IS NOT NULL ORDER BY seq", EVENT, runId);
    }

    /** Full timeline (history + audit) after an event id, for the UI / SSE stream. */
    public List<HistoryEvent> events(String runId, long afterId, int limit) {
        return jdbc.query("SELECT * FROM workflow_event WHERE run_id = ? AND id > ? ORDER BY id LIMIT ?", EVENT, runId, afterId, limit);
    }

    // ------------------------------------------------------------------------------------------------ scheduling

    /**
     * Three index-friendly queries instead of one OR: new/woken runs, due timers, and expired leases (crashed or
     * partitioned workers). For the last two, the time they became due counts as their queue time.
     */
    public List<Candidate> candidates(long now, int limit) {
        List<Candidate> out = new ArrayList<>();
        out.addAll(jdbc.query("SELECT id, lease_version, queued_at FROM workflow_run WHERE status = 'RUNNABLE' ORDER BY queued_at LIMIT ?",
                (rs, i) -> new Candidate(rs.getString(1), rs.getLong(2), RunStatus.RUNNABLE, rs.getLong(3)), limit));
        out.addAll(jdbc.query("SELECT id, lease_version, wake_at FROM workflow_run WHERE status = 'WAITING' AND wake_at <= ? ORDER BY wake_at LIMIT ?",
                (rs, i) -> new Candidate(rs.getString(1), rs.getLong(2), RunStatus.WAITING, rs.getLong(3)), now, limit));
        out.addAll(jdbc.query("SELECT id, lease_version, lease_expires_at FROM workflow_run WHERE status = 'RUNNING' AND lease_expires_at < ? ORDER BY lease_expires_at LIMIT ?",
                (rs, i) -> new Candidate(rs.getString(1), rs.getLong(2), RunStatus.RUNNING, rs.getLong(3)), now, limit));
        return out;
    }

    /** Lock and claim one row in one short transaction. Rotate the first queue for each attempt. */
    public Optional<Lease> claimNext(String workerId, long ttl, int offset, java.util.Set<String> excludeIds,
                                     java.util.Collection<String> supportedTypes) {
        return tx.execute(s -> {
            long now = clock.millis();
            List<String> excluded = excludeIds.isEmpty()
                    ? List.of() : excludeIds.stream().sorted().toList();
            String excludeClause = excluded.isEmpty() ? ""
                    : " AND id NOT IN (" + String.join(",", Collections.nCopies(excluded.size(), "?")) + ")";
            List<String> types = supportedTypes.stream().sorted().toList();
            if (types.isEmpty()) return Optional.empty();
            String typeClause = " AND workflow_type IN (" + String.join(",", Collections.nCopies(types.size(), "?")) + ")";
            for (int i = 0; i < 3; i++) {
                RunStatus state = switch ((offset + i) % 3) {
                    case 0 -> RunStatus.RUNNABLE;
                    case 1 -> RunStatus.WAITING;
                    default -> RunStatus.RUNNING;
                };
                String time = switch (state) {
                    case RUNNABLE -> "queued_at";
                    case WAITING -> "wake_at";
                    default -> "lease_expires_at";
                };
                String timeClause = switch (state) {
                    case RUNNABLE -> "";
                    case WAITING -> " AND wake_at IS NOT NULL AND wake_at <= ?";
                    default -> " AND lease_expires_at IS NOT NULL AND lease_expires_at < ?";
                };
                List<Object> args = new ArrayList<>();
                args.add(state.name());
                if (state != RunStatus.RUNNABLE) args.add(now);
                args.addAll(excluded);
                args.addAll(types);
                var rows = jdbc.query("SELECT id, lease_version, " + time + " FROM workflow_run WHERE status=?"
                        + timeClause + excludeClause + typeClause + " ORDER BY " + time + " LIMIT 1 FOR UPDATE SKIP LOCKED",
                        (rs, n) -> new Candidate(rs.getString(1), rs.getLong(2), state, rs.getLong(3)), args.toArray());
                if (!rows.isEmpty()) return tryAcquire(rows.getFirst(), workerId, ttl);
            }
            return Optional.empty();
        });
    }

    /**
     * Compare-and-set acquisition. The WHERE clause re-checks that the run is still claimable (another worker may
     * have taken it, or the old owner may have renewed its lease since we read it) and bumps the fencing version.
     */
    public Optional<Lease> tryAcquire(Candidate c, String workerId, long leaseMillis) {
        long now = clock.millis();
        int n = jdbc.update("""
                        UPDATE workflow_run
                           SET status = 'RUNNING', lease_owner = ?, lease_version = lease_version + 1, lease_expires_at = ?,
                               wake_at = NULL, waiting_signal = NULL, executions = executions + 1, updated_at = ?
                         WHERE id = ? AND lease_version = ?
                           AND (status = 'RUNNABLE'
                                OR (status = 'WAITING' AND wake_at <= ?)
                                OR (status = 'RUNNING' AND lease_expires_at < ?))""",
                workerId, now + leaseMillis, now, c.id(), c.leaseVersion(), now, now);
        if (n == 0) return Optional.empty();
        boolean recovered = c.status() == RunStatus.RUNNING;
        long version = c.leaseVersion() + 1;
        insertEvent(c.id(), null, recovered ? EventType.RUN_RECOVERED : EventType.RUN_ACQUIRED, workerId, null, workerId, version, now);
        return Optional.of(new Lease(c.id(), workerId, version, c.queuedAt(), recovered));
    }

    public Heartbeat heartbeat(Lease lease, long leaseMillis) {
        long now = clock.millis();
        int n = jdbc.update("UPDATE workflow_run SET lease_expires_at = ? WHERE id = ? AND lease_version = ? AND status = 'RUNNING'",
                now + leaseMillis, lease.runId(), lease.version());
        if (n == 0) return new Heartbeat(false, false);
        Boolean cancel = jdbc.queryForObject("SELECT cancel_requested FROM workflow_run WHERE id = ?", Boolean.class, lease.runId());
        return new Heartbeat(true, Boolean.TRUE.equals(cancel));
    }

    // ------------------------------------------------------------------------------------------------ history

    /** Appends one history event, fenced. A duplicate seq means someone else wrote this step: we lost the lease. */
    public void append(Lease lease, int seq, EventType type, String name, String payload) {
        try {
            tx.executeWithoutResult(s -> {
                long now = fence(lease);
                insertEvent(lease.runId(), seq, type, name, payload, lease.workerId(), lease.version(), now);
            });
        } catch (DuplicateKeyException e) {
            throw new LeaseLostException(lease.runId(), lease.version());
        }
    }

    /** Atomically takes the oldest pending signal with this name and records it in the history at {@code seq}. */
    public Optional<String> consumeSignal(Lease lease, int seq, String name) {
        return tx.execute(s -> {
            long now = fence(lease);
            List<Map<String, Object>> rows = jdbc.queryForList(
                    "SELECT id, payload FROM workflow_signal WHERE run_id = ? AND name = ? AND consumed_seq IS NULL ORDER BY id LIMIT 1",
                    lease.runId(), name);
            if (rows.isEmpty()) return Optional.<String>empty();
            Object payload = rows.get(0).get("payload");
            String p = payload == null ? "null" : payload.toString();
            jdbc.update("UPDATE workflow_signal SET consumed_seq = ? WHERE id = ?", seq, ((Number) rows.get(0).get("id")).longValue());
            insertEvent(lease.runId(), seq, EventType.SIGNAL_RECEIVED, name, p, lease.workerId(), lease.version(), now);
            return Optional.of(p);
        });
    }

    // ------------------------------------------------------------------------------------------------ transitions

    /**
     * Releases the run into WAITING. Closes the lost-wake-up race: a signal that arrived after the workflow looked
     * for it, but before this transaction, is still pending - then the run goes straight back to RUNNABLE.
     */
    public void suspend(Lease lease, Long wakeAt, String waitingSignal) {
        tx.executeWithoutResult(s -> {
            long now = fence(lease);
            boolean pendingSignal = waitingSignal != null && jdbc.queryForObject(
                    "SELECT COUNT(*) FROM workflow_signal WHERE run_id = ? AND name = ? AND consumed_seq IS NULL",
                    Long.class, lease.runId(), waitingSignal) > 0;
            boolean cancel = Boolean.TRUE.equals(jdbc.queryForObject(
                    "SELECT cancel_requested FROM workflow_run WHERE id = ?", Boolean.class, lease.runId()));
            RunStatus next = pendingSignal || cancel ? RunStatus.RUNNABLE : RunStatus.WAITING;
            jdbc.update("""
                            UPDATE workflow_run
                               SET status = ?, wake_at = ?, waiting_signal = ?, lease_owner = NULL, lease_expires_at = NULL,
                                   queued_at = ?, updated_at = ?
                             WHERE id = ? AND lease_version = ?""",
                    next.name(), next == RunStatus.WAITING ? wakeAt : null, next == RunStatus.WAITING ? waitingSignal : null,
                    now, now, lease.runId(), lease.version());
            String detail = (wakeAt != null ? "until " + wakeAt : "") + (waitingSignal != null ? " signal " + waitingSignal : "");
            insertEvent(lease.runId(), null, EventType.RUN_SUSPENDED, detail.trim(), null, lease.workerId(), lease.version(), now);
        });
    }

    public void complete(Lease lease, String output) {
        finish(lease, RunStatus.COMPLETED, output, null, EventType.RUN_COMPLETED);
    }

    public void fail(Lease lease, String error) {
        finish(lease, RunStatus.FAILED, null, error, EventType.RUN_FAILED);
    }

    public void cancel(Lease lease) {
        finish(lease, RunStatus.CANCELLED, null, "cancelled", EventType.RUN_CANCELLED);
    }

    /**
     * Terminal transition plus the completion notification in <b>one transaction</b> (transactional outbox):
     * the callback is sent iff the run really finished, even if the process dies right after the commit.
     */
    private void finish(Lease lease, RunStatus status, String output, String error, EventType event) {
        tx.executeWithoutResult(s -> {
            long now = fence(lease);
            jdbc.update("""
                            UPDATE workflow_run
                               SET status = ?, output = ?, error = ?, lease_owner = NULL, lease_expires_at = NULL,
                                   wake_at = NULL, waiting_signal = NULL, updated_at = ?
                             WHERE id = ? AND lease_version = ?""",
                    status.name(), output, error, now, lease.runId(), lease.version());
            insertEvent(lease.runId(), null, event, null, error, lease.workerId(), lease.version(), now);
            enqueueCallback(lease.runId(), status, output, error, now);
        });
    }

    /** Fencing check that doubles as the row lock for the rest of the transaction. Returns "now". */
    private long fence(Lease lease) {
        long now = clock.millis();
        int n = jdbc.update("UPDATE workflow_run SET updated_at = ? WHERE id = ? AND lease_version = ? AND status = 'RUNNING'",
                now, lease.runId(), lease.version());
        if (n == 0) throw new LeaseLostException(lease.runId(), lease.version());
        return now;
    }

    // ------------------------------------------------------------------------------------------------ external API

    /** @return false when the run does not exist or has already finished */
    public boolean signal(String runId, String name, String payload) {
        Boolean ok = tx.execute(s -> {
            long now = clock.millis();
            // queued_at is assigned before status: MySQL evaluates SET clauses left to right
            int n = jdbc.update("""
                            UPDATE workflow_run
                               SET queued_at = CASE WHEN status = 'WAITING' THEN ? ELSE queued_at END,
                                   status = CASE WHEN status = 'WAITING' THEN 'RUNNABLE' ELSE status END,
                                   updated_at = ?
                             WHERE id = ? AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')""",
                    now, now, runId);
            if (n == 0) return false;
            jdbc.update("INSERT INTO workflow_signal (run_id, name, payload, consumed_seq, created_at) VALUES (?,?,?,NULL,?)",
                    runId, name, payload, now);
            insertEvent(runId, null, EventType.SIGNAL_SENT, name, payload, null, null, now);
            return true;
        });
        return Boolean.TRUE.equals(ok);
    }

    /**
     * Idle runs are cancelled directly (bumping the version so a concurrent acquire loses its CAS); a running run is
     * flagged and its owner stops at the next step.
     */
    public boolean requestCancel(String runId) {
        Boolean ok = tx.execute(s -> {
            long now = clock.millis();
            int n = jdbc.update("""
                            UPDATE workflow_run
                               SET status = 'CANCELLED', lease_version = lease_version + 1, wake_at = NULL,
                                   waiting_signal = NULL, error = 'cancelled', updated_at = ?
                             WHERE id = ? AND status IN ('RUNNABLE', 'WAITING')""", now, runId);
            if (n == 1) {
                insertEvent(runId, null, EventType.RUN_CANCELLED, null, null, null, null, now);
                enqueueCallback(runId, RunStatus.CANCELLED, null, "cancelled", now);
                return true;
            }
            return jdbc.update("UPDATE workflow_run SET cancel_requested = TRUE, updated_at = ? WHERE id = ? AND status = 'RUNNING'",
                    now, runId) == 1;
        });
        return Boolean.TRUE.equals(ok);
    }

    public void audit(String runId, EventType type, String name, String payload, String workerId) {
        insertEvent(runId, null, type, name, payload, workerId, null, clock.millis());
    }

    // ------------------------------------------------------------------------------------------------ outbox

    private void enqueueCallback(String runId, RunStatus status, String output, String error, long now) {
        String url = jdbc.queryForObject("SELECT callback_url FROM workflow_run WHERE id = ?", String.class, runId);
        if (url == null || url.isBlank()) return;
        String payload = "{\"runId\":\"" + runId + "\",\"status\":\"" + status.name() + "\",\"output\":"
                + (output == null ? "null" : output) + ",\"error\":" + (error == null ? "null" : quote(error)) + "}";
        jdbc.update("INSERT INTO outbox (run_id, url, payload, attempts, next_attempt_at, dispatched_at, created_at) VALUES (?,?,?,0,?,NULL,?)",
                runId, url, payload, now, now);
    }

    public List<OutboxRow> dueOutbox(long now, int limit) {
        return jdbc.query("SELECT id, run_id, url, payload, attempts, next_attempt_at FROM outbox WHERE dispatched_at IS NULL AND next_attempt_at <= ? ORDER BY next_attempt_at LIMIT ?",
                (rs, i) -> new OutboxRow(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getInt(5), rs.getLong(6)),
                now, limit);
    }

    /** CAS claim so that only one node delivers a given message per attempt window. */
    public boolean claimOutbox(OutboxRow row, long claimUntil) {
        return jdbc.update("UPDATE outbox SET next_attempt_at = ?, attempts = attempts + 1 WHERE id = ? AND next_attempt_at = ? AND dispatched_at IS NULL",
                claimUntil, row.id(), row.nextAttemptAt()) == 1;
    }

    public void markDispatched(long id) {
        jdbc.update("UPDATE outbox SET dispatched_at = ? WHERE id = ?", clock.millis(), id);
    }

    public void rescheduleOutbox(long id, long nextAttemptAt) {
        jdbc.update("UPDATE outbox SET next_attempt_at = ? WHERE id = ?", nextAttemptAt, id);
    }

    // ------------------------------------------------------------------------------------------------ stats

    public Map<String, Long> countByStatus() {
        Map<String, Long> out = new LinkedHashMap<>();
        for (RunStatus s : RunStatus.values()) out.put(s.name(), 0L);
        jdbc.query("SELECT status, COUNT(*) FROM workflow_run GROUP BY status",
                rs -> {
                    out.put(rs.getString(1), rs.getLong(2));
                });
        return out;
    }

    public long historyEventsSince(long sinceMillis) {
        Long n = jdbc.queryForObject("SELECT COUNT(*) FROM workflow_event WHERE seq IS NOT NULL AND created_at >= ?", Long.class, sinceMillis);
        return n == null ? 0 : n;
    }

    public Map<String, Long> runningByWorker() {
        Map<String, Long> out = new LinkedHashMap<>();
        jdbc.query("SELECT lease_owner, COUNT(*) FROM workflow_run WHERE status = 'RUNNING' GROUP BY lease_owner",
                rs -> {
                    out.put(rs.getString(1), rs.getLong(2));
                });
        return out;
    }

    public long countEvents(EventType type) {
        Long n = jdbc.queryForObject("SELECT COUNT(*) FROM workflow_event WHERE event_type = ?", Long.class, type.name());
        return n == null ? 0 : n;
    }

    public JdbcTemplate jdbc() {
        return jdbc;
    }

    // ------------------------------------------------------------------------------------------------ helpers

    private void insertEvent(String runId, Integer seq, EventType type, String name, String payload, String workerId,
                             Long leaseVersion, long now) {
        jdbc.update("INSERT INTO workflow_event (run_id, seq, event_type, name, payload, worker_id, lease_version, created_at) VALUES (?,?,?,?,?,?,?,?)",
                runId, seq, type.name(), name, payload, workerId, leaseVersion, now);
    }

    private static String quote(String s) {
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "") + "\"";
    }
}
