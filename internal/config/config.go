package config

import (
	"os"
	"strconv"
)

type Config struct {
	APIAddr          string
	DatabaseURL      string
	RedisAddr        string
	RedisPassword    string
	RedisDB          int
	WorkerConcurrency int
	JobMaxAttempts   int
	JobLeaseSeconds  int
}

func Load() Config {
	return Config{
		APIAddr:           get("API_ADDR", ":8080"),
		DatabaseURL:       get("DATABASE_URL", "postgres://taskflow:taskflow@localhost:5432/taskflow?sslmode=disable"),
		RedisAddr:         get("REDIS_ADDR", "localhost:6379"),
		RedisPassword:     get("REDIS_PASSWORD", ""),
		RedisDB:           getInt("REDIS_DB", 0),
		WorkerConcurrency: getInt("WORKER_CONCURRENCY", 4),
		JobMaxAttempts:    getInt("JOB_MAX_ATTEMPTS", 5),
		JobLeaseSeconds:   getInt("JOB_LEASE_SECONDS", 60),
	}
}

func get(key, fallback string) string {
	if value := os.Getenv(key); value != "" { return value }
	return fallback
}

func getInt(key string, fallback int) int {
	value, err := strconv.Atoi(os.Getenv(key))
	if err != nil || value <= 0 { return fallback }
	return value
}
