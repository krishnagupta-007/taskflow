package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/krishnagupta-007/taskflow/internal/domain"
	"github.com/krishnagupta-007/taskflow/internal/queue"
	"github.com/krishnagupta-007/taskflow/internal/store"
)

type Handler struct {
	Store       *store.Store
	Queue       *queue.Queue
	MaxAttempts int
}

type createRequest struct {
	TaskType string          `json:"task_type"`
	Payload  json.RawMessage `json:"payload"`
}

func (h *Handler) Register(r *gin.Engine) {
	r.GET("/health", h.health)
	r.POST("/api/v1/jobs", h.create)
	r.GET("/api/v1/jobs", h.list)
	r.GET("/api/v1/jobs/:id", h.get)
	r.GET("/api/v1/dead-letter", h.deadLetter)
}

func (h *Handler) health(c *gin.Context) {
	ctx, cancel := contextTimeout(c, 2*time.Second)
	defer cancel()
	if err := h.Store.DB.Ping(ctx); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unhealthy", "dependency": "postgres"})
		return
	}
	if err := h.Queue.Client.Ping(ctx).Err(); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unhealthy", "dependency": "redis"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "healthy", "service": "taskflow-api"})
}

func (h *Handler) create(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	var req createRequest
	if err := decoder.Decode(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON request"})
		return
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		c.JSON(http.StatusBadRequest, gin.H{"error": "request must contain exactly one JSON object"})
		return
	}
	if err := domain.Validate(req.TaskType, req.Payload); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "task_type and a valid JSON payload are required"})
		return
	}
	key := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
	if key == "" || len(key) > 200 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Idempotency-Key is required and must be 200 characters or fewer"})
		return
	}
	job := domain.Job{ID: uuid.New(), TaskType: req.TaskType, Payload: req.Payload, MaxAttempts: h.MaxAttempts, IdempotencyKey: key}
	ctx, cancel := contextTimeout(c, 5*time.Second)
	defer cancel()
	saved, created, err := h.Store.Create(ctx, job)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not persist job"})
		return
	}
	if created || saved.Status == domain.StatusQueued || saved.Status == domain.StatusRetrying {
		if err := h.Queue.Enqueue(ctx, saved.ID); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "job saved but queue unavailable; retry with the same Idempotency-Key"})
			return
		}
	}
	c.Header("Location", "/api/v1/jobs/"+saved.ID.String())
	status := http.StatusAccepted
	if !created {
		status = http.StatusOK
	}
	c.JSON(status, gin.H{"job": saved, "created": created})
}

func (h *Handler) get(c *gin.Context) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid job ID"})
		return
	}
	job, err := h.Store.Get(c.Request.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not retrieve job"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"job": job})
}

func (h *Handler) list(c *gin.Context) {
	limit := 20
	if raw := c.Query("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 100 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "limit must be between 1 and 100"})
			return
		}
		limit = parsed
	}
	jobs, err := h.Store.List(c.Request.Context(), limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not list jobs"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"jobs": jobs, "count": len(jobs)})
}

func (h *Handler) deadLetter(c *gin.Context) {
	ctx, cancel := contextTimeout(c, 2*time.Second)
	defer cancel()
	ids, err := h.Queue.Client.ZRevRange(ctx, "taskflow:dead", 0, 49).Result()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not read dead-letter queue"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"job_ids": ids, "count": len(ids)})
}

func contextTimeout(c *gin.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(c.Request.Context(), timeout)
}
