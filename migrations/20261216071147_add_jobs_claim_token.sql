-- +goose Up
ALTER TABLE jobs ADD COLUMN claim_token UUID;

ALTER TABLE jobs ADD CONSTRAINT jobs_claim_state_check CHECK (
    (state = 'running' AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL)
    OR (state <> 'running' AND claim_token IS NULL AND lease_expires_at IS NULL)
);

-- +goose Down
ALTER TABLE jobs DROP CONSTRAINT jobs_claim_state_check, DROP COLUMN claim_token;
