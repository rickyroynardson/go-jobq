package dto

import "time"

// Retention applies independently to each terminal state. Zero disables deletion.
type Retention struct {
	Succeeded time.Duration
	Failed    time.Duration
}

type PrunedJobs struct {
	Succeeded int64
	Failed    int64
}
