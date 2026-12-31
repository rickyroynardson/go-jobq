package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rickyroynardson/go-jobq/internal/dto"
)

var ErrClaimLost = errors.New("repository: claim is no longer active")

type JobRepository struct {
	pool *pgxpool.Pool
}

func NewJobRepository(pool *pgxpool.Pool) *JobRepository {
	return &JobRepository{pool: pool}
}

const jobColumns = `jobs.id::text, jobs.queue, jobs.type, jobs.payload, jobs.state,
	jobs.run_at, jobs.created_at, jobs.updated_at, jobs.attempts, jobs.max_attempts,
	COALESCE(jobs.last_error, '')`

func jobFields(j *dto.Job) []any {
	return []any{&j.ID, &j.Queue, &j.Type, &j.Payload, &j.State,
		&j.RunAt, &j.CreatedAt, &j.UpdatedAt, &j.Attempts, &j.MaxAttempts, &j.LastError}
}

// Enqueue uses PostgreSQL 19's DO SELECT to return the winning row without
// updating it. OLD is populated only when the key already exists.
func (r *JobRepository) Enqueue(ctx context.Context, p dto.EnqueueParams) (dto.EnqueueResult, error) {
	const q = `
		INSERT INTO jobs (queue, type, payload, run_at, max_attempts, enqueue_traceparent, idempotency_key)
		VALUES ($1, $2, $3::jsonb, COALESCE($4::timestamptz, now()), $5, NULLIF($6, ''), NULLIF($7, ''))
		ON CONFLICT (queue, type, idempotency_key) WHERE idempotency_key IS NOT NULL
		DO SELECT
		RETURNING ` + jobColumns + `, OLD.id IS NOT NULL`

	p = p.WithDefaults()
	var result dto.EnqueueResult
	fields := append(jobFields(&result.Job), &result.Deduplicated)
	err := r.pool.QueryRow(ctx, q, p.Queue, p.Type, p.Payload, p.RunAt, p.MaxAttempts,
		p.EnqueueTraceparent, p.IdempotencyKey).Scan(fields...)
	if err != nil {
		return dto.EnqueueResult{}, fmt.Errorf("repository: enqueue: %w", err)
	}
	return result, nil
}

// Dequeue atomically claims the next ready job, marks it running and
// sets a lease expiring after lease. Queues limits the claim to the given
// queues; an empty slice matches any queue.
func (r *JobRepository) Dequeue(ctx context.Context, queues []string, lease time.Duration) (dto.DequeueResult, error) {
	if queues == nil {
		queues = []string{}
	}

	// Final attempts can expire without a Nack. Clean up a bounded batch
	// even when the candidate query returns no job.
	const q = `
		WITH exhausted AS (
			SELECT id FROM jobs
			WHERE state = 'running' AND lease_expires_at <= now()
				AND attempts = max_attempts
				AND (cardinality($1::text[]) = 0 OR queue = ANY($1::text[]))
			ORDER BY lease_expires_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 100
		), cleanup AS (
			UPDATE jobs
			SET state = 'failed', claim_token = NULL, lease_expires_at = NULL,
				updated_at = now()
			FROM exhausted WHERE jobs.id = exhausted.id
			RETURNING 1
		), candidate AS (
			SELECT id, GREATEST(created_at, run_at, lease_expires_at) AS ready_at
			FROM jobs
			-- Running jobs already passed run_at when claimed. Keeping this
			-- bound common lets the ordered scan stop before future jobs.
			WHERE run_at <= now()
				AND (
					state = 'queued'
					OR (state = 'running' AND lease_expires_at <= now())
				)
				AND attempts < max_attempts
				AND (cardinality($1::text[]) = 0 OR queue = ANY($1::text[]))
			ORDER BY run_at, created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		), claimed AS (
			UPDATE jobs
			SET state = 'running',
				attempts = attempts + 1,
				claim_token = gen_random_uuid(),
				lease_expires_at = now() + make_interval(secs => $2::double precision),
				updated_at = now()
			FROM candidate
			WHERE jobs.id = candidate.id
			RETURNING ` + jobColumns + `, jobs.claim_token::text, jobs.lease_expires_at, candidate.ready_at,
				COALESCE(jobs.enqueue_traceparent, '')
		)
		SELECT summary.expired, claimed.*
		FROM (SELECT count(*) AS expired FROM cleanup) summary
		LEFT JOIN claimed ON true`

	rows, err := r.pool.Query(ctx, q, queues, lease.Seconds())
	if err != nil {
		return dto.DequeueResult{}, fmt.Errorf("repository: dequeue: %w", err)
	}
	return pgx.CollectExactlyOneRow(rows, scanDequeue)
}

func scanDequeue(row pgx.CollectableRow) (dto.DequeueResult, error) {
	var result dto.DequeueResult
	// A NULL job ID means cleanup ran without a claim. pgx skips nil destinations.
	fields := make([]any, len(row.RawValues()))
	fields[0] = &result.ExpiredFinalAttempts
	if row.RawValues()[1] != nil {
		c := &dto.Claim{}
		result.Claim = c
		fields = append(fields[:1], jobFields(&c.Job)...)
		fields = append(fields, &c.Token, &c.LeaseExpiresAt, &c.ReadyAt, &c.EnqueueTraceparent)
	}
	err := row.Scan(fields...)
	return result, err
}

// Heartbeat checks expiry after taking the row lock, since a competing
// transaction may hold the lock until after the lease expires.
func (r *JobRepository) Heartbeat(ctx context.Context, claim dto.ClaimParams, lease time.Duration) (time.Time, error) {
	const q = `
		WITH owned AS (
			SELECT id, lease_expires_at FROM jobs
			WHERE id = $1 AND claim_token = $2 AND state = 'running'
			FOR UPDATE
		)
		UPDATE jobs
		SET lease_expires_at = GREATEST(owned.lease_expires_at,
				clock_timestamp() + make_interval(secs => $3::double precision)),
			updated_at = clock_timestamp()
		FROM owned
		WHERE jobs.id = owned.id AND owned.lease_expires_at > clock_timestamp()
		RETURNING jobs.lease_expires_at`

	var deadline time.Time
	err := r.pool.QueryRow(ctx, q, claim.JobID, claim.ClaimToken, lease.Seconds()).Scan(&deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, ErrClaimLost
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("repository: heartbeat: %w", err)
	}
	return deadline, nil
}

// Ack checks ownership and completes the job in the same statement.
func (r *JobRepository) Ack(ctx context.Context, p dto.ClaimParams) error {
	const q = `
		UPDATE jobs
		SET state = 'succeeded', claim_token = NULL, lease_expires_at = NULL,
			updated_at = now()
		WHERE id = $1 AND claim_token = $2
			AND state = 'running' AND lease_expires_at > clock_timestamp()`

	tag, err := r.pool.Exec(ctx, q, p.JobID, p.ClaimToken)
	if err != nil {
		return fmt.Errorf("repository: ack: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrClaimLost
	}
	return nil
}

// PostgreSQL indexes this schedule by the stored attempt count, starting at 1.
// Later attempts reuse the final delay, keeping Nack a single atomic update.
var retrySeconds = []int32{5, 10, 20, 40, 80, 160, 300}

func (r *JobRepository) Nack(ctx context.Context, p dto.NackParams) (dto.NackResult, error) {
	const q = `
		UPDATE jobs
		SET state = CASE WHEN attempts < max_attempts THEN 'queued'::job_state ELSE 'failed'::job_state END,
			run_at = CASE WHEN attempts < max_attempts THEN
				now() + make_interval(secs => ($4::int[])[LEAST(GREATEST(attempts, 1), cardinality($4::int[]))])
				ELSE run_at END,
			last_error = NULLIF($3, ''), claim_token = NULL, lease_expires_at = NULL,
			updated_at = now()
		WHERE id = $1 AND claim_token = $2
			AND state = 'running' AND lease_expires_at > clock_timestamp()
		RETURNING state, CASE WHEN state = 'queued' THEN run_at END, attempts, max_attempts`

	var result dto.NackResult
	err := r.pool.QueryRow(ctx, q, p.JobID, p.ClaimToken, p.ErrorMessage, retrySeconds).
		Scan(&result.State, &result.NextRunAt, &result.Attempts, &result.MaxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return dto.NackResult{}, ErrClaimLost
	}
	if err != nil {
		return dto.NackResult{}, fmt.Errorf("repository: nack: %w", err)
	}
	return result, nil
}
