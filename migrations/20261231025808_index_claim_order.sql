-- +goose Up
CREATE INDEX jobs_claim_order_idx ON jobs (run_at, created_at, id)
    WHERE state IN ('queued', 'running') AND attempts < max_attempts;

-- +goose Down
DROP INDEX jobs_claim_order_idx;
