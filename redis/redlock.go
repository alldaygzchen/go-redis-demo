package redis

import (
	"context"
	"time"

	"github.com/go-redis/redis/v8"
)

type RedlockService struct {
	clients []*redis.Client
}

func NewRedlockService(clients []*redis.Client) *RedlockService {
	return &RedlockService{clients: clients}
}

func (r *RedlockService) Lock(ctx context.Context, resource, lockID string, ttl time.Duration) (bool, error) {
	
	// set if not exists
	for _, client := range r.clients {
		ok, err := client.SetNX(ctx, resource, lockID, ttl).Result()
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}

func (r *RedlockService) Unlock(ctx context.Context, resource, lockID string) error {
	script := `
		if redis.call("get", KEYS[1]) == ARGV[1] then
			return redis.call("del", KEYS[1])
		else
			return 0
		end
	`
	for _, client := range r.clients {
		client.Eval(ctx, script, []string{resource}, lockID)
	}
	return nil
}