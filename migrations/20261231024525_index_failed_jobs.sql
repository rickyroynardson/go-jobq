-- +goose Up
CREATE INDEX jobs_failed_idx ON jobs (updated_at DESC, id DESC)
    WHERE state = 'failed';

-- +goose Down
DROP INDEX jobs_failed_idx;
