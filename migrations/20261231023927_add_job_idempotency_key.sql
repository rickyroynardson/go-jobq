-- +goose Up
ALTER TABLE jobs ADD COLUMN idempotency_key varchar(255);

CREATE UNIQUE INDEX jobs_idempotency_idx ON jobs (queue, type, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- +goose Down
ALTER TABLE jobs DROP COLUMN idempotency_key;
