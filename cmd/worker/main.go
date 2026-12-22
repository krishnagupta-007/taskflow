package main

import (
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/krishnagupta-007/taskflow/internal/config"
	"github.com/krishnagupta-007/taskflow/internal/queue"
	"github.com/krishnagupta-007/taskflow/internal/store"
	"github.com/krishnagupta-007/taskflow/internal/worker"
)

func main() {
	cfg := config.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	db, err := store.New(ctx, cfg.DatabaseURL); if err != nil { log.Fatal(err) }
	defer db.DB.Close()
	if err := db.Migrate(ctx); err != nil { log.Fatal(err) }
	q := queue.New(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB, time.Duration(cfg.JobLeaseSeconds)*time.Second)
	defer q.Close()
	if err := q.Client.Ping(ctx).Err(); err != nil { log.Fatal(err) }
	cancel()

	runCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	pool := &worker.Worker{Store:db, Queue:q, Processor:worker.DemoProcessor{}, MaxAttempts:cfg.JobMaxAttempts, Logger:logger}
	pool.Run(runCtx, cfg.WorkerConcurrency)
}
