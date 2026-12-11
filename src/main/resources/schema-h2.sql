CREATE TABLE IF NOT EXISTS workflow_run (
    id               VARCHAR(64)  PRIMARY KEY,
    workflow_type    VARCHAR(128) NOT NULL,
    status           VARCHAR(16)  NOT NULL,
    input            CLOB,
    output           CLOB,
    error            CLOB,
    lease_owner      VARCHAR(128),
    lease_version    BIGINT       NOT NULL DEFAULT 0,
    lease_expires_at BIGINT,
    wake_at          BIGINT,
    waiting_signal   VARCHAR(256),
    cancel_requested BOOLEAN      NOT NULL DEFAULT FALSE,
    callback_url     VARCHAR(1024),
    executions       INT          NOT NULL DEFAULT 0,
    queued_at        BIGINT       NOT NULL,
    created_at       BIGINT       NOT NULL,
    updated_at       BIGINT       NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_run_status_queued ON workflow_run (status, queued_at);
CREATE INDEX IF NOT EXISTS idx_run_status_wake ON workflow_run (status, wake_at);
CREATE INDEX IF NOT EXISTS idx_run_status_lease ON workflow_run (status, lease_expires_at);
CREATE INDEX IF NOT EXISTS idx_run_created ON workflow_run (created_at);

CREATE TABLE IF NOT EXISTS workflow_event (
    id            BIGINT AUTO_INCREMENT PRIMARY KEY,
    run_id        VARCHAR(64) NOT NULL,
    seq           INT,
    event_type    VARCHAR(32) NOT NULL,
    name          VARCHAR(256),
    payload       CLOB,
    worker_id     VARCHAR(128),
    lease_version BIGINT,
    created_at    BIGINT      NOT NULL,
    CONSTRAINT uk_event_run_seq UNIQUE (run_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_event_run_id ON workflow_event (run_id, id);
CREATE INDEX IF NOT EXISTS idx_event_created ON workflow_event (created_at);

CREATE TABLE IF NOT EXISTS workflow_signal (
    id           BIGINT AUTO_INCREMENT PRIMARY KEY,
    run_id       VARCHAR(64)  NOT NULL,
    name         VARCHAR(256) NOT NULL,
    payload      CLOB,
    consumed_seq INT,
    created_at   BIGINT       NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_signal_run_name ON workflow_signal (run_id, name);

CREATE TABLE IF NOT EXISTS outbox (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    run_id          VARCHAR(64)   NOT NULL,
    url             VARCHAR(1024) NOT NULL,
    payload         CLOB          NOT NULL,
    attempts        INT           NOT NULL DEFAULT 0,
    next_attempt_at BIGINT        NOT NULL,
    dispatched_at   BIGINT,
    created_at      BIGINT        NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_outbox_due ON outbox (dispatched_at, next_attempt_at);

CREATE TABLE IF NOT EXISTS sent_email (
    idempotency_key VARCHAR(256) PRIMARY KEY,
    run_id          VARCHAR(64)  NOT NULL,
    recipient       VARCHAR(256) NOT NULL,
    subject         VARCHAR(512),
    body            CLOB,
    sent_at         BIGINT       NOT NULL
);
