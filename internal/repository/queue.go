package repository

import (
	"context"
	"fmt"

	"github.com/rickyroynardson/go-jobq/internal/dto"
)

// QueueStats uses the same eligibility and wait-time rules as Dequeue.
func (r *JobRepository) QueueStats(ctx context.Context) (dto.QueueStats, error) {
	const q = `
		WITH pending AS (
			SELECT state, run_at, lease_expires_at,
				CASE WHEN attempts < max_attempts AND (
					(state = 'queued' AND run_at <= now()) OR
					(state = 'running' AND lease_expires_at <= now())
				) THEN GREATEST(created_at, run_at, lease_expires_at) END AS ready_at
			FROM jobs WHERE state <> 'succeeded'
		)
		SELECT count(*) FILTER (WHERE state = 'queued'),
			count(ready_at),
			count(*) FILTER (WHERE state = 'queued' AND run_at > now()),
			count(*) FILTER (WHERE state = 'running' AND lease_expires_at > now()),
			count(*) FILTER (WHERE state = 'running' AND lease_expires_at <= now()),
			count(*) FILTER (WHERE state = 'failed'),
			COALESCE(EXTRACT(epoch FROM now() - min(ready_at)), 0)::float8
		FROM pending`

	var s dto.QueueStats
	err := r.pool.QueryRow(ctx, q).Scan(&s.Depth, &s.Ready, &s.Scheduled,
		&s.Running, &s.Expired, &s.Failed, &s.OldestReadySeconds)
	if err != nil {
		return dto.QueueStats{}, fmt.Errorf("repository: queue stats: %w", err)
	}
	return s, nil
}
