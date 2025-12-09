package redis

import (
	"context"
	"strconv"

	"github.com/go-redis/redis/v8"
)

type LeaderboardService struct {
	client *redis.Client
}

func NewLeaderboardService(client *redis.Client) *LeaderboardService {
	return &LeaderboardService{client: client}
}

func (l *LeaderboardService) UpdateScore(ctx context.Context, leaderboard, player, scoreStr string) error {
	score, _ := strconv.ParseFloat(scoreStr, 64)
	return l.client.ZAdd(ctx, leaderboard, &redis.Z{
		Score:  score,
		Member: player,
	}).Err()
}

func (l *LeaderboardService) GetTop(ctx context.Context, leaderboard string, count int64) ([]redis.Z, error) {
	return l.client.ZRevRangeWithScores(ctx, leaderboard, 0, count-1).Result()
}