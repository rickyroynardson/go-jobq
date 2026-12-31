package dto

import "time"

const DefaultQueue = "default"
const DefaultMaxAttempts = 3

type Job struct {
	ID          string
	Queue       string
	Type        string
	Payload     []byte
	State       string
	RunAt       time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
	Attempts    int32
	MaxAttempts int32
	LastError   string
}

type Claim struct {
	EnqueueTraceparent string
	Job                Job
	Token              string
	LeaseExpiresAt     time.Time
	ReadyAt            time.Time // Eligibility for this attempt, before the lease was replaced.
}

type DequeueResult struct {
	Claim                *Claim // Nil when no job was available.
	ExpiredFinalAttempts int64
}

type EnqueueParams struct {
	EnqueueTraceparent string `json:"-"`
	IdempotencyKey     string `json:"idempotency_key" validate:"omitempty,jobname,max=255"`
	Queue              string `json:"queue" validate:"omitempty,jobname"`
	Type               string `json:"type" validate:"required,jobname"`
	Payload            []byte
	RunAt              *time.Time // nil uses the database clock
	MaxAttempts        int32      `json:"max_attempts" validate:"gte=0"`
}

type EnqueueResult struct {
	Job          Job
	Deduplicated bool
}

type DequeueParams struct {
	Queues       []string `json:"queues" validate:"dive,jobname"`
	LeaseSeconds int32    `json:"lease_seconds" validate:"gte=0"`
}

type ClaimParams struct {
	JobID      string `json:"job_id" validate:"required,uuid_rfc4122"`
	ClaimToken string `json:"claim_token" validate:"required,uuid_rfc4122"`
}

type NackParams struct {
	ClaimParams
	ErrorMessage string `json:"error_message" validate:"excludes=\x00"`
}

type HeartbeatParams struct {
	ClaimParams
	LeaseSeconds int32 `json:"lease_seconds" validate:"gte=0"`
}

type NackResult struct {
	State       string
	NextRunAt   *time.Time
	Attempts    int32
	MaxAttempts int32
}

func LeaseDuration(seconds int32, defaultLease time.Duration) time.Duration {
	if seconds == 0 {
		return defaultLease
	}
	return time.Duration(seconds) * time.Second
}

func (p EnqueueParams) WithDefaults() EnqueueParams {
	if p.MaxAttempts == 0 {
		p.MaxAttempts = DefaultMaxAttempts
	}
	if p.Queue == "" {
		p.Queue = DefaultQueue
	}
	if len(p.Payload) == 0 {
		p.Payload = []byte("{}")
	}
	return p
}
