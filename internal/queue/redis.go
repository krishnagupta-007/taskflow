package queue

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type Queue struct {
	Client *redis.Client
	Lease  time.Duration
}

func New(addr, password string, db int, lease time.Duration) *Queue {
	return &Queue{Client: redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db}), Lease: lease}
}

var enqueueScript = redis.NewScript(`
local id = ARGV[1]
if redis.call('ZSCORE', KEYS[1], id) or redis.call('ZSCORE', KEYS[2], id) then return 0 end
redis.call('ZADD', KEYS[1], tonumber(ARGV[2]), id)
return 1
`)

func (q *Queue) Enqueue(ctx context.Context, id uuid.UUID) error {
	return enqueueScript.Run(ctx, q.Client, []string{"taskflow:ready", "taskflow:processing"}, id.String(), time.Now().Unix()).Err()
}

var claimScript = redis.NewScript(`
local now = tonumber(ARGV[1])
local lease = tonumber(ARGV[2])
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now)
for _, id in ipairs(expired) do
  redis.call('ZREM', KEYS[2], id)
  redis.call('ZADD', KEYS[1], now, id)
end
local item = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 1)
if #item == 0 then return nil end
local id = item[1]
redis.call('ZREM', KEYS[1], id)
redis.call('ZADD', KEYS[2], now + lease, id)
local attempt = redis.call('HINCRBY', KEYS[3], id, 1)
return {id, tostring(attempt)}
`)

func (q *Queue) Claim(ctx context.Context) (uuid.UUID, int, error) {
	result, err := claimScript.Run(ctx, q.Client, []string{"taskflow:ready", "taskflow:processing", "taskflow:attempts"}, time.Now().Unix(), int64(q.Lease.Seconds())).Result()
	if err == redis.Nil {
		return uuid.Nil, 0, nil
	}
	if err != nil {
		return uuid.Nil, 0, err
	}
	values, ok := result.([]interface{})
	if !ok || len(values) != 2 {
		return uuid.Nil, 0, fmt.Errorf("unexpected claim response: %T", result)
	}
	id, err := uuid.Parse(fmt.Sprint(values[0]))
	if err != nil {
		return uuid.Nil, 0, err
	}
	attempt, err := strconv.Atoi(fmt.Sprint(values[1]))
	return id, attempt, err
}

func (q *Queue) Ack(ctx context.Context, id uuid.UUID) error {
	pipe := q.Client.TxPipeline()
	pipe.ZRem(ctx, "taskflow:processing", id.String())
	pipe.HDel(ctx, "taskflow:attempts", id.String())
	_, err := pipe.Exec(ctx)
	return err
}

var retryScript = redis.NewScript(`
local id = ARGV[1]
local now = tonumber(ARGV[2])
local delay = tonumber(ARGV[3])
local attempt = tonumber(ARGV[4])
local maxAttempts = tonumber(ARGV[5])
redis.call('ZREM', KEYS[1], id)
if attempt >= maxAttempts then
  redis.call('ZADD', KEYS[2], now, id)
  return 1
end
redis.call('ZADD', KEYS[3], now + delay, id)
return 0
`)

func (q *Queue) Retry(ctx context.Context, id uuid.UUID, attempt, maxAttempts int, delay time.Duration) (bool, error) {
	result, err := retryScript.Run(ctx, q.Client, []string{"taskflow:processing", "taskflow:dead", "taskflow:ready"}, id.String(), time.Now().Unix(), int64(delay.Seconds()), attempt, maxAttempts).Int()
	return result == 1, err
}

func (q *Queue) Close() error { return q.Client.Close() }
