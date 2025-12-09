package redis

import (
	"context"
	"log"

	"github.com/go-redis/redis/v8"
)

type StreamService struct {
	client *redis.Client
}

func NewStreamService(client *redis.Client) *StreamService {
	return &StreamService{client: client}
}

func (s *StreamService) Produce(ctx context.Context, stream, event, data string) error {
	_, err := s.client.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]interface{}{
			"event": event,
			"data":  data,
		},
	}).Result()
	return err
}

func (s *StreamService) StartConsumer(ctx context.Context) {
	for {
		streams, err := s.client.XRead(ctx, &redis.XReadArgs{
			Streams: []string{"events", "0"},
			Count:   1,
			Block:   0,
		}).Result()

		if err != nil {
			log.Printf("Stream error: %v", err)
			continue
		}

		for _, msg := range streams[0].Messages {
			log.Printf("Stream: ID=%s, Event=%s, Data=%s",
				msg.ID,
				msg.Values["event"],
				msg.Values["data"])
		}
	}
}