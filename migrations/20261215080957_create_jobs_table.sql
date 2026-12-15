-- +goose Up
CREATE TYPE job_state AS ENUM('queued', 'running', 'succeeded');

CREATE TABLE jobs(
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    queue TEXT NOT NULL DEFAULT 'default',
    type TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}',
    state job_state NOT NULL DEFAULT 'queued',
    run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX jobs_ready_idx ON jobs(state, run_at) WHERE state = 'queued';

-- +goose Down
DROP TABLE jobs;
DROP TYPE job_state;