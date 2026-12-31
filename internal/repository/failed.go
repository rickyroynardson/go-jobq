package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/rickyroynardson/go-jobq/internal/dto"
)

var ErrFailureChanged = errors.New("repository: failure is no longer current")

// ListFailedJobs uses the failure time and ID for stable ordering across ties.
func (r *JobRepository) ListFailedJobs(ctx context.Context, p dto.ListFailedParams) (dto.FailedPage, error) {
	const q = `
		SELECT id::text, updated_at, queue, type, attempts, max_attempts,
			left(COALESCE(last_error, ''), 1024)
		FROM jobs
		WHERE state = 'failed' AND ($1::text = '' OR queue = $1)
			AND ($2::timestamptz IS NULL OR (updated_at, id) < ($2, $3::uuid))
		ORDER BY updated_at DESC, id DESC
		LIMIT $4`

	if p.PageSize == 0 {
		p.PageSize = 25
	}
	var afterTime, afterID any
	if p.After != nil {
		afterTime, afterID = p.After.FailedAt, p.After.JobID
	}
	rows, err := r.pool.Query(ctx, q, p.Queue, afterTime, afterID, p.PageSize+1)
	if err != nil {
		return dto.FailedPage{}, fmt.Errorf("repository: list failed jobs: %w", err)
	}
	defer rows.Close()
	var page dto.FailedPage
	for rows.Next() {
		if len(page.Jobs) == int(p.PageSize) {
			page.NextAfter = &page.Jobs[len(page.Jobs)-1].Failure
			break
		}
		var job dto.FailedJob
		if err := rows.Scan(&job.Failure.JobID, &job.Failure.FailedAt, &job.Queue, &job.Type,
			&job.Attempts, &job.MaxAttempts, &job.LastError); err != nil {
			return dto.FailedPage{}, fmt.Errorf("repository: scan failed job: %w", err)
		}
		page.Jobs = append(page.Jobs, job)
	}
	return page, rows.Err()
}

// RetryFailedJob restores the original attempt budget without creating a new
// job or changing its idempotency key and enqueue trace context.
func (r *JobRepository) RetryFailedJob(ctx context.Context, ref dto.FailureRef) error {
	const q = `
		UPDATE jobs
		SET state = 'queued', attempts = 0, last_error = NULL,
			run_at = now(), updated_at = now()
		WHERE id = $1 AND state = 'failed' AND updated_at = $2`
	tag, err := r.pool.Exec(ctx, q, ref.JobID, ref.FailedAt)
	if err != nil {
		return fmt.Errorf("repository: retry failed job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrFailureChanged
	}
	return nil
}
