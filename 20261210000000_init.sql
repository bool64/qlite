-- +goose Up
-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS message
(
    `id`           INTEGER      NOT NULL PRIMARY KEY,
    `created_at`   INTEGER      NOT NULL DEFAULT 0,
    `try_after`    INTEGER      NOT NULL DEFAULT 0,
    `started_at`   INTEGER      NOT NULL DEFAULT 0,
    `processed_at` INTEGER      NOT NULL DEFAULT 0,
    `elapsed`      REAL         NOT NULL DEFAULT 0,
    `topic`        VARCHAR(255) NOT NULL DEFAULT '',
    `header`       TEXT                  DEFAULT NULL,
    `payload`      TEXT                  DEFAULT NULL,
    `error`        TEXT         NOT NULL DEFAULT '',
    `tries`        INTEGER      NOT NULL DEFAULT 0,
    `on_success`   TEXT                  DEFAULT NULL,
    `result`       TEXT                  DEFAULT NULL
);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE INDEX IF NOT EXISTS message_poll ON message (topic, processed_at, try_after);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS message_archive
(
    `id`           INTEGER      NOT NULL PRIMARY KEY,
    `created_at`   INTEGER      NOT NULL DEFAULT 0,
    `try_after`    INTEGER      NOT NULL DEFAULT 0,
    `started_at`   INTEGER      NOT NULL DEFAULT 0,
    `processed_at` INTEGER      NOT NULL DEFAULT 0,
    `elapsed`      REAL         NOT NULL DEFAULT 0,
    `topic`        VARCHAR(255) NOT NULL DEFAULT '',
    `header`       TEXT                  DEFAULT NULL,
    `payload`      TEXT                  DEFAULT NULL,
    `error`        TEXT         NOT NULL DEFAULT '',
    `tries`        INTEGER      NOT NULL DEFAULT 0,
    `on_success`   TEXT                  DEFAULT NULL,
    `result`       TEXT                  DEFAULT NULL
);
-- +goose StatementEnd
