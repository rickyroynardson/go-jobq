-- +goose Up
ALTER TABLE jobs ADD COLUMN enqueue_traceparent varchar(55);

-- +goose Down
ALTER TABLE jobs DROP COLUMN enqueue_traceparent;
