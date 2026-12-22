package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/krishnagupta-007/taskflow/internal/domain"
)

//go:embed schema.sql
var schema string

type Store struct { DB *pgxpool.Pool }

func New(ctx context.Context, databaseURL string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil { return nil, fmt.Errorf("parse database URL: %w", err) }
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil { return nil, fmt.Errorf("connect to PostgreSQL: %w", err) }
	if err := db.Ping(ctx); err != nil { db.Close(); return nil, fmt.Errorf("ping PostgreSQL: %w", err) }
	return &Store{DB: db}, nil
}

func (s *Store) Migrate(ctx context.Context) error {
	if _, err := s.DB.Exec(ctx, schema); err != nil {
		return fmt.Errorf("apply embedded schema: %w", err)
	}
	return nil
}

func (s *Store) Create(ctx context.Context, job domain.Job) (domain.Job, bool, error) {
	row := s.DB.QueryRow(ctx, `
INSERT INTO jobs (id, task_type, payload, status, max_attempts, idempotency_key)
VALUES ($1,$2,$3,'queued',$4,NULLIF($5,''))
ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
RETURNING id, task_type, payload, status, attempts, max_attempts, COALESCE(idempotency_key,''), COALESCE(last_error,''), created_at, updated_at, finished_at`,
		job.ID, job.TaskType, []byte(job.Payload), job.MaxAttempts, job.IdempotencyKey)
	created, err := scanJob(row)
	if err == nil { return created, true, nil }
	if !errors.Is(err, pgx.ErrNoRows) { return domain.Job{}, false, fmt.Errorf("insert job: %w", err) }
	existing, err := s.GetByIdempotencyKey(ctx, job.IdempotencyKey)
	if err != nil { return domain.Job{}, false, err }
	return existing, false, nil
}

func (s *Store) Get(ctx context.Context, id uuid.UUID) (domain.Job, error) {
	job, err := scanJob(s.DB.QueryRow(ctx, `SELECT id,task_type,payload,status,attempts,max_attempts,COALESCE(idempotency_key,''),COALESCE(last_error,''),created_at,updated_at,finished_at FROM jobs WHERE id=$1`, id))
	if errors.Is(err, pgx.ErrNoRows) { return domain.Job{}, ErrNotFound }
	if err != nil { return domain.Job{}, fmt.Errorf("get job: %w", err) }
	return job, nil
}

func (s *Store) GetByIdempotencyKey(ctx context.Context, key string) (domain.Job, error) {
	job, err := scanJob(s.DB.QueryRow(ctx, `SELECT id,task_type,payload,status,attempts,max_attempts,COALESCE(idempotency_key,''),COALESCE(last_error,''),created_at,updated_at,finished_at FROM jobs WHERE idempotency_key=$1`, key))
	if err != nil { return domain.Job{}, fmt.Errorf("get idempotent job: %w", err) }
	return job, nil
}

func (s *Store) List(ctx context.Context, limit int) ([]domain.Job, error) {
	rows, err := s.DB.Query(ctx, `SELECT id,task_type,payload,status,attempts,max_attempts,COALESCE(idempotency_key,''),COALESCE(last_error,''),created_at,updated_at,finished_at FROM jobs ORDER BY created_at DESC LIMIT $1`, limit)
	if err != nil { return nil, err }
	defer rows.Close()
	jobs := make([]domain.Job, 0)
	for rows.Next() { job, err := scanJob(rows); if err != nil { return nil, err }; jobs = append(jobs, job) }
	return jobs, rows.Err()
}

func (s *Store) MarkRunning(ctx context.Context, id uuid.UUID, attempts int) error {
	_, err := s.DB.Exec(ctx, `UPDATE jobs SET status='running', attempts=$2, updated_at=NOW() WHERE id=$1 AND status NOT IN ('succeeded','dead')`, id, attempts)
	return err
}

func (s *Store) Complete(ctx context.Context, id uuid.UUID) error {
	_, err := s.DB.Exec(ctx, `UPDATE jobs SET status='succeeded', last_error=NULL, updated_at=NOW(), finished_at=NOW() WHERE id=$1`, id)
	return err
}

func (s *Store) Fail(ctx context.Context, id uuid.UUID, attempts int, message string, dead bool) error {
	status := domain.StatusRetrying
	if dead { status = domain.StatusDead }
	_, err := s.DB.Exec(ctx, `UPDATE jobs SET status=$2, attempts=$3, last_error=$4, updated_at=NOW(), finished_at=CASE WHEN $2='dead' THEN NOW() ELSE NULL END WHERE id=$1`, id, status, attempts, message)
	return err
}

var ErrNotFound = errors.New("job not found")

type scanner interface { Scan(dest ...any) error }
func scanJob(row scanner) (domain.Job, error) {
	var j domain.Job
	err := row.Scan(&j.ID, &j.TaskType, &j.Payload, &j.Status, &j.Attempts, &j.MaxAttempts, &j.IdempotencyKey, &j.LastError, &j.CreatedAt, &j.UpdatedAt, &j.FinishedAt)
	return j, err
}
