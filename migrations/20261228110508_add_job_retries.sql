-- +goose Up
ALTER TYPE job_state ADD VALUE 'failed';

ALTER TABLE jobs
    ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 3,
    ADD COLUMN last_error TEXT,
    ADD CONSTRAINT jobs_attempts_check CHECK (attempts BETWEEN 0 AND max_attempts),
    ADD CONSTRAINT jobs_max_attempts_check CHECK (max_attempts > 0);

-- +goose Down
ALTER TABLE jobs
    DROP COLUMN attempts,
    DROP COLUMN max_attempts,
    DROP COLUMN last_error;

-- PostgreSQL requires recreating the enum to remove 'failed'.
DELETE FROM jobs WHERE state = 'failed';
DROP INDEX jobs_ready_idx;
DROP INDEX jobs_running_lease_idx;
ALTER TABLE jobs
    DROP CONSTRAINT jobs_claim_state_check,
    ALTER COLUMN state DROP DEFAULT;

ALTER TYPE job_state RENAME TO job_state_with_failed;
CREATE TYPE job_state AS ENUM ('queued', 'running', 'succeeded');
ALTER TABLE jobs ALTER COLUMN state TYPE job_state USING state::text::job_state;
DROP TYPE job_state_with_failed;

ALTER TABLE jobs
    ALTER COLUMN state SET DEFAULT 'queued',
    ADD CONSTRAINT jobs_claim_state_check CHECK (
        (state = 'running' AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR (state <> 'running' AND claim_token IS NULL AND lease_expires_at IS NULL)
    );
CREATE INDEX jobs_ready_idx ON jobs(state, run_at) WHERE state = 'queued';
CREATE INDEX jobs_running_lease_idx ON jobs(lease_expires_at) WHERE state = 'running';
