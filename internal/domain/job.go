package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusRetrying  = "retrying"
	StatusSucceeded = "succeeded"
	StatusDead      = "dead"
)

var ErrInvalidJob = errors.New("invalid job")

type Job struct {
	ID             uuid.UUID       `json:"id"`
	TaskType       string          `json:"task_type"`
	Payload        json.RawMessage `json:"payload"`
	Status         string          `json:"status"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	IdempotencyKey string          `json:"-"`
	LastError      string          `json:"last_error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
}

func Validate(taskType string, payload json.RawMessage) error {
	if len(strings.TrimSpace(taskType)) == 0 || len(taskType) > 100 {
		return ErrInvalidJob
	}
	if len(payload) == 0 || !json.Valid(payload) || string(payload) == "null" {
		return ErrInvalidJob
	}
	return nil
}

func RetryDelay(attempt int) time.Duration {
	if attempt < 1 { attempt = 1 }
	delay := 1 << min(attempt, 8)
	if delay > 300 { delay = 300 }
	return time.Duration(delay) * time.Second
}
