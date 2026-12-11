CREATE TABLE IF NOT EXISTS workflow_run (
    id               VARCHAR(64)  PRIMARY KEY,
    workflow_type    VARCHAR(128) NOT NULL,
    status           VARCHAR(16)  NOT NULL,
    input            MEDIUMTEXT,
    output           MEDIUMTEXT,
    error            TEXT,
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
    updated_at       BIGINT       NOT NULL,
    INDEX idx_run_status_queued (status, queued_at),
    INDEX idx_run_status_wake (status, wake_at),
    INDEX idx_run_status_lease (status, lease_expires_at),
    INDEX idx_run_created (created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS workflow_event (
    id            BIGINT AUTO_INCREMENT PRIMARY KEY,
    run_id        VARCHAR(64) NOT NULL,
    seq           INT,
    event_type    VARCHAR(32) NOT NULL,
    name          VARCHAR(256),
    payload       MEDIUMTEXT,
    worker_id     VARCHAR(128),
    lease_version BIGINT,
    created_at    BIGINT      NOT NULL,
    UNIQUE KEY uk_event_run_seq (run_id, seq),
    INDEX idx_event_run_id (run_id, id),
    INDEX idx_event_created (created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS workflow_signal (
    id           BIGINT AUTO_INCREMENT PRIMARY KEY,
    run_id       VARCHAR(64)  NOT NULL,
    name         VARCHAR(256) NOT NULL,
    payload      MEDIUMTEXT,
    consumed_seq INT,
    created_at   BIGINT       NOT NULL,
    INDEX idx_signal_run_name (run_id, name)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS outbox (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    run_id          VARCHAR(64)   NOT NULL,
    url             VARCHAR(1024) NOT NULL,
    payload         MEDIUMTEXT    NOT NULL,
    attempts        INT           NOT NULL DEFAULT 0,
    next_attempt_at BIGINT        NOT NULL,
    dispatched_at   BIGINT,
    created_at      BIGINT        NOT NULL,
    INDEX idx_outbox_due (dispatched_at, next_attempt_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS sent_email (
    idempotency_key VARCHAR(256) PRIMARY KEY,
    run_id          VARCHAR(64)  NOT NULL,
    recipient       VARCHAR(256) NOT NULL,
    subject         VARCHAR(512),
    body            TEXT,
    sent_at         BIGINT       NOT NULL
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
