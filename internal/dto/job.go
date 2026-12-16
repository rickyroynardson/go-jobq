package dto

import "time"

const DefaultQueue = "default"

type Job struct {
	ID        string
	Queue     string
	Type      string
	Payload   []byte
	State     string
	RunAt     time.Time
	CreatedAt time.Time
	UpdatedAt time.Time
}

type Claim struct {
	Job            Job
	Token          string
	LeaseExpiresAt time.Time
}

type EnqueueParams struct {
	Queue   string `json:"queue" validate:"omitempty,jobname"`
	Type    string `json:"type" validate:"required,jobname"`
	Payload []byte
	RunAt   *time.Time // nil uses the database clock
}

type DequeueParams struct {
	Queues       []string `json:"queues" validate:"dive,jobname"`
	LeaseSeconds int32    `json:"lease_seconds" validate:"gte=0"`
}

type AckParams struct {
	JobID      string `json:"job_id" validate:"required,uuid_rfc4122"`
	ClaimToken string `json:"claim_token" validate:"required,uuid_rfc4122"`
}

func (p DequeueParams) Lease(defaultLease time.Duration) time.Duration {
	if p.LeaseSeconds == 0 {
		return defaultLease
	}
	return time.Duration(p.LeaseSeconds) * time.Second
}

func (p EnqueueParams) WithDefaults() EnqueueParams {
	if p.Queue == "" {
		p.Queue = DefaultQueue
	}
	if len(p.Payload) == 0 {
		p.Payload = []byte("{}")
	}
	return p
}
