package redis

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/go-redis/redis/v8"
)

type Job struct {
	Type    string `json:"type"`
	Payload string `json:"payload"`
}

type QueueService struct {
	client *redis.Client
}

func NewQueueService(client *redis.Client) *QueueService {
	return &QueueService{client: client}
}

func (q *QueueService) Enqueue(ctx context.Context, jobType, payload string) error {
	job := Job{Type: jobType, Payload: payload}
	data, _ := json.Marshal(job)
	return q.client.RPush(ctx, "jobs", data).Err()
}

func (q *QueueService) StartWorker() {
	ctx := context.Background()
	for {
		result, err := q.client.BLPop(ctx, 5*time.Second, "jobs").Result()
		if err != nil {
			continue
		}

		var job Job
		if err := json.Unmarshal([]byte(result[1]), &job); err != nil {
			log.Printf("Invalid job: %v", err)
			continue
		}

		log.Printf("Processing job: %s - %s", job.Type, job.Payload)
		time.Sleep(1 * time.Second)
	}
}