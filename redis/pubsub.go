package redis

import (
	"context"
	"log"

	"github.com/go-redis/redis/v8"
)

type PubSubService struct {
	client *redis.Client
}

func NewPubSubService(client *redis.Client) *PubSubService {
	return &PubSubService{client: client}
}

func (p *PubSubService) Publish(ctx context.Context, channel, message string) error {
	return p.client.Publish(ctx, channel, message).Err()
}

func (p *PubSubService) StartSubscriber(ctx context.Context) {
	pubsub := p.client.Subscribe(ctx, "notifications")
	defer pubsub.Close()

	ch := pubsub.Channel()
	for msg := range ch {
		log.Printf("PubSub Received: %s - %s", msg.Channel, msg.Payload)
	}
}