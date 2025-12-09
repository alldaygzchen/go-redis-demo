package redis

import (
	"context"
	"time"

	"github.com/go-redis/redis/v8"
)

type SessionService struct {
	client *redis.Client
}

func NewSessionService(client *redis.Client) *SessionService {
	return &SessionService{client: client}
}

func (s *SessionService) Set(ctx context.Context, sessionID, userID string, expiration time.Duration) error {
	return s.client.Set(ctx, sessionID, userID, expiration).Err()
}

func (s *SessionService) Get(ctx context.Context, sessionID string) (string, error) {
	return s.client.Get(ctx, sessionID).Result()
}