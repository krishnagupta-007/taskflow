package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/krishnagupta-007/taskflow/internal/domain"
	"github.com/krishnagupta-007/taskflow/internal/queue"
	"github.com/krishnagupta-007/taskflow/internal/store"
)

type Processor interface {
	Process(context.Context, domain.Job) error
}

type Worker struct {
	Store       *store.Store
	Queue       *queue.Queue
	Processor   Processor
	MaxAttempts int
	Logger      *slog.Logger
}

// Run starts a fixed-size worker pool and waits for every worker to stop.
func (w *Worker) Run(ctx context.Context, concurrency int) {
	if concurrency < 1 {
		concurrency = 1
	}
	logger := w.Logger
	if logger == nil {
		logger = slog.Default()
	}

	var workers sync.WaitGroup
	workers.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		workerID := i + 1
		go func() {
			defer workers.Done()
			logger.Info("worker started", "worker_id", workerID)
			for ctx.Err() == nil {
				id, attempt, err := w.Queue.Claim(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					logger.Error("claim job", "worker_id", workerID, "error", err)
					sleep(ctx, time.Second)
					continue
				}
				if id == uuid.Nil {
					sleep(ctx, 250*time.Millisecond)
					continue
				}
				w.handle(ctx, id, attempt, logger)
			}
			logger.Info("worker stopped", "worker_id", workerID)
		}()
	}

	<-ctx.Done()
	workers.Wait()
	logger.Info("worker pool stopped")
}

func (w *Worker) handle(ctx context.Context, id uuid.UUID, attempt int, logger *slog.Logger) {
	job, err := w.Store.Get(ctx, id)
	if err != nil {
		logger.Error("load job", "job_id", id, "error", err)
		w.retry(id, attempt, time.Second, logger)
		return
	}
	if job.Status == domain.StatusSucceeded || job.Status == domain.StatusDead {
		if err := w.Queue.Ack(context.Background(), id); err != nil {
			logger.Error("ack terminal job", "job_id", id, "error", err)
		}
		return
	}

	if err := w.Store.MarkRunning(ctx, id, attempt); err != nil {
		logger.Error("mark job running", "job_id", id, "error", err)
		w.retry(id, attempt, time.Second, logger)
		return
	}

	err = w.Processor.Process(ctx, job)
	if err == nil {
		if dbErr := w.Store.Complete(ctx, id); dbErr != nil {
			logger.Error("persist job completion", "job_id", id, "error", dbErr)
			w.retry(id, attempt, time.Second, logger)
			return
		}
		if ackErr := w.Queue.Ack(context.Background(), id); ackErr != nil {
			logger.Error("ack completed job", "job_id", id, "error", ackErr)
		}
		logger.Info("job completed", "job_id", id, "attempt", attempt)
		return
	}

	dead, queueErr := w.Queue.Retry(context.Background(), id, attempt, w.maxAttempts(job), domain.RetryDelay(attempt))
	if queueErr != nil {
		logger.Error("schedule failed job", "job_id", id, "error", queueErr)
		return
	}
	if dbErr := w.Store.Fail(context.Background(), id, attempt, err.Error(), dead); dbErr != nil {
		logger.Error("persist job failure", "job_id", id, "error", dbErr)
	}
	logger.Warn("job failed", "job_id", id, "attempt", attempt, "dead_lettered", dead, "error", err)
}

func (w *Worker) maxAttempts(job domain.Job) int {
	if job.MaxAttempts > 0 {
		return job.MaxAttempts
	}
	if w.MaxAttempts > 0 {
		return w.MaxAttempts
	}
	return 5
}

func (w *Worker) retry(id uuid.UUID, attempt int, delay time.Duration, logger *slog.Logger) {
	maxAttempts := w.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 5
	}
	dead, err := w.Queue.Retry(context.Background(), id, attempt, maxAttempts, delay)
	if err != nil {
		logger.Error("reschedule job", "job_id", id, "error", err)
		return
	}
	if dead {
		logger.Warn("job moved to dead-letter queue after infrastructure failure", "job_id", id, "attempt", attempt)
	}
}

func sleep(ctx context.Context, duration time.Duration) {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
