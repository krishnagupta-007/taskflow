package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/krishnagupta-007/taskflow/internal/api"
	"github.com/krishnagupta-007/taskflow/internal/config"
	"github.com/krishnagupta-007/taskflow/internal/queue"
	"github.com/krishnagupta-007/taskflow/internal/store"
)

func main() {
	cfg := config.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := store.New(ctx, cfg.DatabaseURL); if err != nil { log.Fatal(err) }
	defer db.DB.Close()
	if err := db.Migrate(ctx); err != nil { log.Fatal(err) }
	q := queue.New(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB, time.Duration(cfg.JobLeaseSeconds)*time.Second)
	defer q.Close()
	if err := q.Client.Ping(ctx).Err(); err != nil { log.Fatal(err) }

	if os.Getenv("APP_ENV") == "production" { gin.SetMode(gin.ReleaseMode) }
	router := gin.New()
	router.Use(gin.Recovery(), gin.Logger())
	(&api.Handler{Store:db, Queue:q, MaxAttempts:cfg.JobMaxAttempts}).Register(router)

	server := &http.Server{Addr:cfg.APIAddr, Handler:router, ReadHeaderTimeout:5*time.Second}
	go func() { slog.Info("TaskFlow API listening", "address", cfg.APIAddr); if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed { log.Fatal(err) } }()
	stop := make(chan os.Signal, 1); signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM); <-stop
	shutdown, done := context.WithTimeout(context.Background(), 10*time.Second); defer done()
	if err := server.Shutdown(shutdown); err != nil { slog.Error("server shutdown", "error", err) }
}
