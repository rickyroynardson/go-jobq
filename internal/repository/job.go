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

var ErrNoJob = errors.New("repository: no job ready")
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

// Enqueue inserts a job and returns the stored row.
func (r *JobRepository) Enqueue(ctx context.Context, p dto.EnqueueParams) (dto.Job, error) {
	const q = `
		INSERT INTO jobs (queue, type, payload, run_at, max_attempts)
		VALUES ($1, $2, $3::jsonb, COALESCE($4::timestamptz, now()), $5)
		RETURNING ` + jobColumns

	p = p.WithDefaults()
	var j dto.Job
	err := r.pool.QueryRow(ctx, q, p.Queue, p.Type, p.Payload, p.RunAt, p.MaxAttempts).Scan(jobFields(&j)...)
	if err != nil {
		return dto.Job{}, fmt.Errorf("repository: enqueue: %w", err)
	}
	return j, nil
}

// Dequeue atomically claims the next ready job, marks it running and
// sets a lease expiring after lease. Queues limits the claim to the given
// queues; an empty slice matches any queue. It returns ErrNoJob when
// nothing is ready.
func (r *JobRepository) Dequeue(ctx context.Context, queues []string, lease time.Duration) (dto.Claim, error) {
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
		), candidate AS (
			SELECT id
			FROM jobs
			WHERE (
					(state = 'queued' AND run_at <= now())
					OR (state = 'running' AND lease_expires_at <= now())
				)
				AND attempts < max_attempts
				AND (cardinality($1::text[]) = 0 OR queue = ANY($1::text[]))
			ORDER BY run_at, created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE jobs
		SET state = 'running',
			attempts = attempts + 1,
			claim_token = gen_random_uuid(),
			lease_expires_at = now() + make_interval(secs => $2::double precision),
			updated_at = now()
		FROM candidate
		WHERE jobs.id = candidate.id
		RETURNING ` + jobColumns + `, jobs.claim_token::text, jobs.lease_expires_at`

	var claim dto.Claim
	fields := append(jobFields(&claim.Job), &claim.Token, &claim.LeaseExpiresAt)
	err := r.pool.QueryRow(ctx, q, queues, lease.Seconds()).Scan(fields...)
	if errors.Is(err, pgx.ErrNoRows) {
		return dto.Claim{}, ErrNoJob
	}
	if err != nil {
		return dto.Claim{}, fmt.Errorf("repository: dequeue: %w", err)
	}
	return claim, nil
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
