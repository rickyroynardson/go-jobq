package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/rickyroynardson/go-jobq/internal/dto"
)

// PruneJobs deletes at most limit rows per terminal state. Each selection
// uses its own partial index and budget so successes cannot starve failures.
func (r *JobRepository) PruneJobs(ctx context.Context, keep dto.Retention, limit int) (dto.PrunedJobs, error) {
	const q = `
		WITH succeeded AS (
			SELECT id FROM jobs
			WHERE state = 'succeeded' AND $1::bigint > 0
				AND updated_at < now() - $1 * interval '1 second'
			ORDER BY updated_at, id
			FOR UPDATE SKIP LOCKED LIMIT $3
		), failed AS (
			SELECT id FROM jobs
			WHERE state = 'failed' AND $2::bigint > 0
				AND updated_at < now() - $2 * interval '1 second'
			ORDER BY updated_at, id
			FOR UPDATE SKIP LOCKED LIMIT $3
		), removed AS (
			DELETE FROM jobs USING (
				SELECT id FROM succeeded UNION ALL SELECT id FROM failed
			) AS expired
			WHERE jobs.id = expired.id
			RETURNING jobs.state
		)
		SELECT count(*) FILTER (WHERE state = 'succeeded'),
			count(*) FILTER (WHERE state = 'failed')
		FROM removed`

	var deleted dto.PrunedJobs
	err := r.pool.QueryRow(ctx, q, int64(keep.Succeeded/time.Second), int64(keep.Failed/time.Second), limit).
		Scan(&deleted.Succeeded, &deleted.Failed)
	if err != nil {
		return dto.PrunedJobs{}, fmt.Errorf("repository: prune jobs: %w", err)
	}
	return deleted, nil
}
