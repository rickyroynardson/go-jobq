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

type JobRepository struct {
	pool *pgxpool.Pool
}

func NewJobRepository(pool *pgxpool.Pool) *JobRepository {
	return &JobRepository{pool: pool}
}

const jobColumns = `jobs.id::text, jobs.queue, jobs.type, jobs.payload, jobs.state, jobs.run_at, jobs.created_at, jobs.updated_at`

func scanJob(row pgx.Row) (dto.Job, error) {
	var j dto.Job
	err := row.Scan(&j.ID, &j.Queue, &j.Type, &j.Payload, &j.State, &j.RunAt, &j.CreatedAt, &j.UpdatedAt)
	return j, err
}

// Enqueue inserts a job and returns the stored row.
func (r *JobRepository) Enqueue(ctx context.Context, p dto.EnqueueParams) (dto.Job, error) {
	const q = `
		INSERT INTO jobs (queue, type, payload, run_at)
		VALUES ($1, $2, $3::jsonb, COALESCE($4::timestamptz, now()))
		RETURNING ` + jobColumns

	p = p.WithDefaults()
	j, err := scanJob(r.pool.QueryRow(ctx, q, p.Queue, p.Type, p.Payload, p.RunAt))
	if err != nil {
		return dto.Job{}, fmt.Errorf("repository: enqueue: %w", err)
	}
	return j, nil
}

// Dequeue atomically claims the next ready job, marks it running and
// sets a lease expiring after lease. Queues limits the claim to the given
// queues; an empty slice matches any queue. It returns ErrNoJob when
// nothing is ready.
func (r *JobRepository) Dequeue(ctx context.Context, queues []string, lease time.Duration) (dto.Job, error) {
	if queues == nil {
		queues = []string{}
	}

	const q = `
		WITH candidate AS (
			SELECT id
			FROM jobs
			WHERE (
					(state = 'queued' AND run_at <= now())
					OR (state = 'running' AND lease_expires_at <= now())
				)
				AND (cardinality($1::text[]) = 0 OR queue = ANY($1::text[]))
			ORDER BY run_at, created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE jobs
		SET state = 'running',
			lease_expires_at = now() + make_interval(secs => $2::double precision),
			updated_at = now()
		FROM candidate
		WHERE jobs.id = candidate.id
		RETURNING ` + jobColumns

	j, err := scanJob(r.pool.QueryRow(ctx, q, queues, lease.Seconds()))
	if errors.Is(err, pgx.ErrNoRows) {
		return dto.Job{}, ErrNoJob
	}
	if err != nil {
		return dto.Job{}, fmt.Errorf("repository: dequeue: %w", err)
	}
	return j, nil
}
