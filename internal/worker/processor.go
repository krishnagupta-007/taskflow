package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/krishnagupta-007/taskflow/internal/domain"
)

type DemoProcessor struct{}

func (DemoProcessor) Process(ctx context.Context, job domain.Job) error {
	var payload struct {
		Fail       bool `json:"fail"`
		DurationMS int  `json:"duration_ms"`
	}
	if err := json.Unmarshal(job.Payload, &payload); err != nil { return fmt.Errorf("decode payload: %w", err) }
	if payload.DurationMS < 0 || payload.DurationMS > 30000 { return errors.New("duration_ms must be between 0 and 30000") }
	if payload.DurationMS > 0 {
		timer := time.NewTimer(time.Duration(payload.DurationMS) * time.Millisecond); defer timer.Stop()
		select { case <-ctx.Done(): return ctx.Err(); case <-timer.C: }
	}
	if payload.Fail { return errors.New("demo task requested failure") }
	return nil
}
