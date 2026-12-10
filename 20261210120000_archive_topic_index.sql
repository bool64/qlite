-- +goose Up
-- +goose StatementBegin
CREATE INDEX IF NOT EXISTS message_archive_topic ON message_archive (topic, id);
-- +goose StatementEnd
