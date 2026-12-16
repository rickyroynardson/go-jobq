-- +goose Up
ALTER TABLE jobs ADD COLUMN lease_expires_at TIMESTAMPTZ;

-- Supports re-delivery of jobs whose claim lease has expired.
CREATE INDEX jobs_running_lease_idx ON jobs(lease_expires_at) WHERE state = 'running';

-- +goose Down
ALTER TABLE jobs DROP COLUMN lease_expires_at;
