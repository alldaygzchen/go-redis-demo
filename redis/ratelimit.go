package redis

import (
	"context"
	"time"

	"github.com/go-redis/redis/v8"
)

type RateLimitService struct {
	client *redis.Client
}

func NewRateLimitService(client *redis.Client) *RateLimitService {
	return &RateLimitService{client: client}
}

func (r *RateLimitService) Allow(ctx context.Context, key string, maxRequests uint, window time.Duration) bool {
	now := time.Now().Unix()
	windowStart := now - int64(window.Seconds())

	r.client.ZRemRangeByScore(ctx, key, "0", string(windowStart))

	r.client.ZAdd(ctx, key, &redis.Z{
		Score:  float64(now),
		Member: now,
	})

	r.client.Expire(ctx, key, window)

	count, _ := r.client.ZCard(ctx, key).Result()
	return count <= int64(maxRequests)
}