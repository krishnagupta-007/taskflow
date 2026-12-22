package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/krishnagupta-007/taskflow/internal/domain"
	"github.com/krishnagupta-007/taskflow/internal/queue"
	"github.com/krishnagupta-007/taskflow/internal/store"
)

type Processor interface { Process(context.Context, domain.Job) error }
type Worker struct { Store *store.Store; Queue *queue.Queue; Processor Processor; MaxAttempts int; Logger *slog.Logger }

func (w *Worker) Run(ctx context.Context, concurrency int) {
	for i := 0; i < concurrency; i++ {
		go func(workerID int) {
			w.Logger.Info("worker started", "worker_id", workerID)
			for ctx.Err() == nil {
				id, attempt, err := w.Queue.Claim(ctx)
				if err != nil { if ctx.Err() != nil { return }; w.Logger.Error("claim job", "error", err); sleep(ctx, time.Second); continue }
				if id == uuid.Nil { sleep(ctx, 250*time.Millisecond); continue }
				w.handle(ctx, id, attempt)
			}
		}(i + 1)
	}
	<-ctx.Done()
	w.Logger.Info("worker pool stopping")
}

func (w *Worker) handle(ctx context.Context, id uuid.UUID, attempt int) {
	job, err := w.Store.Get(ctx, id)
	if err != nil { w.Logger.Error("load job", "job_id", id, "error", err); _, _ = w.Queue.Retry(context.Background(), id, attempt, w.MaxAttempts, time.Second); return }
	if job.Status == domain.StatusSucceeded || job.Status == domain.StatusDead { _ = w.Queue.Ack(context.Background(), id); return }
	if err := w.Store.MarkRunning(ctx, id, attempt); err != nil { w.Logger.Error("mark running", "job_id", id, "error", err); _, _ = w.Queue.Retry(context.Background(), id, attempt, w.MaxAttempts, time.Second); return }
	err = w.Processor.Process(ctx, job)
	if err == nil {
		if dbErr := w.Store.Complete(ctx, id); dbErr != nil { w.Logger.Error("complete job in database", "job_id", id, "error", dbErr); _, _ = w.Queue.Retry(context.Background(), id, attempt, w.MaxAttempts, time.Second); return }
		if ackErr := w.Queue.Ack(context.Background(), id); ackErr != nil { w.Logger.Error("ack job", "job_id", id, "error", ackErr) }
		w.Logger.Info("job completed", "job_id", id, "attempt", attempt)
		return
	}
	dead, queueErr := w.Queue.Retry(context.Background(), id, attempt, w.MaxAttempts, domain.RetryDelay(attempt))
	if queueErr != nil { w.Logger.Error("schedule retry", "job_id", id, "error", queueErr); return }
	if dbErr := w.Store.Fail(ctx, id, attempt, err.Error(), dead); dbErr != nil { w.Logger.Error("persist job failure", "job_id", id, "error", dbErr) }
	w.Logger.Warn("job failed", "job_id", id, "attempt", attempt, "dead_lettered", dead, "error", err)
}

func sleep(ctx context.Context, duration time.Duration) {
	timer := time.NewTimer(duration); defer timer.Stop()
	select { case <-ctx.Done(): case <-timer.C: }
}
