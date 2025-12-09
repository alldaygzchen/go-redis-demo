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

func (p *PubSubService) Subscribe(ctx context.Context, channels ...string) *redis.PubSub {
	return p.client.Subscribe(ctx, channels...)
}

func (p *PubSubService) StartSubscriber(ctx context.Context, channels ...string) {
	pubsub := p.client.Subscribe(ctx, channels...)
	defer pubsub.Close()

	for msg := range pubsub.Channel(){
		log.Printf("PubSub Received: %s - %s", msg.Channel, msg.Payload)
	}
}