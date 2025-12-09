package redis

import (
	"context"
	"log"
	"time"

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

// Consume reads a single message from a stream, blocking for a certain duration.
// It's suitable for use cases like Server-Sent Events (SSE).
func (s *StreamService) Consume(ctx context.Context, streamName, lastID string, block time.Duration) ([]redis.XStream, error) {
	return s.client.XRead(ctx, &redis.XReadArgs{
		Streams: []string{streamName, lastID},
		Count:   1,
		Block:   block,
	}).Result()
}

func (s *StreamService) StartConsumer(ctx context.Context, streamName string) {
	lastID := "$"
	for {
		streams, err := s.client.XRead(ctx, &redis.XReadArgs{
			Streams: []string{streamName, lastID},
			Count:   1,
			Block:   0,
		}).Result()

		if err != nil {
			log.Printf("Stream error: %v", err)
			time.Sleep(time.Second)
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