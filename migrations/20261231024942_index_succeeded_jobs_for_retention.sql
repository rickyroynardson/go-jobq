-- +goose Up
CREATE INDEX jobs_succeeded_idx ON jobs (updated_at, id)
    WHERE state = 'succeeded';

-- +goose Down
DROP INDEX jobs_succeeded_idx;
