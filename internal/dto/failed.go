package dto

import "time"

type FailureRef struct {
	JobID    string    `json:"job_id" validate:"required,uuid_rfc4122"`
	FailedAt time.Time `json:"failed_at" validate:"required"`
}

type FailedJob struct {
	Failure     FailureRef
	Queue       string
	Type        string
	Attempts    int32
	MaxAttempts int32
	LastError   string
}

type ListFailedParams struct {
	Queue    string `json:"queue" validate:"omitempty,jobname"`
	PageSize int32  `json:"page_size" validate:"gte=0,lte=100"`
	After    *FailureRef
}

type FailedPage struct {
	Jobs      []FailedJob
	NextAfter *FailureRef
}

func (p FailureRef) Validate() error       { return validateParams(p) }
func (p ListFailedParams) Validate() error { return validateParams(p) }
