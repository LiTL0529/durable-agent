package io.durableagent.engine;

public enum EventType {
    // ---- history events: have a seq, drive replay ----
    ACTIVITY_COMPLETED, ACTIVITY_FAILED,
    TIMER_STARTED, TIMER_FIRED,
    SIGNAL_RECEIVED, SIGNAL_TIMED_OUT,
    SIDE_EFFECT,
    // ---- audit events: no seq, timeline only ----
    RUN_CREATED, RUN_ACQUIRED, RUN_RECOVERED, RUN_SUSPENDED, RUN_COMPLETED, RUN_FAILED, RUN_CANCELLED,
    LEASE_LOST, SIGNAL_SENT, LOG
}
