package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"redis_demo/redis"

	"github.com/gin-gonic/gin"
	redisClient "github.com/go-redis/redis/v8"
	"github.com/google/uuid"
)

var (
	ctx = context.Background()
)

type App struct {
	cache       *redis.CacheService
	redlock     *redis.RedlockService
	pubsub      *redis.PubSubService
	ratelimit   *redis.RateLimitService
	session     *redis.SessionService
	queue       *redis.QueueService
	leaderboard *redis.LeaderboardService
	stream      *redis.StreamService
}


func main() {

	ctx := context.Background()

	// Initialize Redis clients
	redisClients := map[string]*redisClient.Client{
		"cache":       redisClient.NewClient(&redisClient.Options{Addr: os.Getenv("REDIS_CACHE_ADDR")}),
		"redlock":     redisClient.NewClient(&redisClient.Options{Addr: os.Getenv("REDIS_REDLOCK_ADDR")}),
		"pubsub":      redisClient.NewClient(&redisClient.Options{Addr: os.Getenv("REDIS_PUBSUB_ADDR")}),
		"ratelimit":   redisClient.NewClient(&redisClient.Options{Addr: os.Getenv("REDIS_RATELIMIT_ADDR")}),
		"session":     redisClient.NewClient(&redisClient.Options{Addr: os.Getenv("REDIS_SESSION_ADDR")}),
		"queue":       redisClient.NewClient(&redisClient.Options{Addr: os.Getenv("REDIS_QUEUE_ADDR")}),
		"leaderboard": redisClient.NewClient(&redisClient.Options{Addr: os.Getenv("REDIS_LEADERBOARD_ADDR")}),
		"stream":      redisClient.NewClient(&redisClient.Options{Addr: os.Getenv("REDIS_STREAM_ADDR")}),
	}

	// Initialize services
	app := &App{
		cache:       redis.NewCacheService(redisClients["cache"]),
		redlock:     redis.NewRedlockService([]*redisClient.Client{redisClients["redlock"]}),
		pubsub:      redis.NewPubSubService(redisClients["pubsub"]),
		ratelimit:   redis.NewRateLimitService(redisClients["ratelimit"]),
		session:     redis.NewSessionService(redisClients["session"]),
		queue:       redis.NewQueueService(redisClients["queue"]),
		leaderboard: redis.NewLeaderboardService(redisClients["leaderboard"]),
		stream:      redis.NewStreamService(redisClients["stream"]),
	}

	// Start background workers
	go app.pubsub.StartSubscriber(ctx,"notifications", "alerts")
	
	// queue
	go app.queue.StartWorker()
	
	// stream
	go app.stream.StartConsumer(ctx, "events")
	go app.stream.StartConsumer(ctx, "user-activity")

	// Setup Gin
	r := gin.Default()

	// Routes
	r.POST("/cache", app.setCache)
	r.GET("/cache/:key", app.getCache)

	r.GET("/leaderboard", app.getLeaderboard)
	r.POST("/leaderboard", app.updateLeaderboard)

	r.POST("/publish", app.publishMessage)
	
	
	r.POST("/lock", app.acquireLock)
	r.POST("/unlock", app.releaseLock)

	// r.GET("/subscribe", app.subscribeEndpoint) // SSE for demo

	r.GET("/rate-limited", app.rateLimitedHandler)

	r.POST("/session", app.createSession)
	r.GET("/session/:id", app.getSession)

	r.POST("/job", app.enqueueJob)


	r.POST("/stream", app.produceStream)
	r.GET("/stream", app.consumeStream) // SSE for demo

	log.Println("Server starting on :8080")
	r.Run(":8888") // Inside container
}





// Handler Examples
// cache 
func (a *App) setCache(c *gin.Context) {
	ctx := c.Request.Context()
	key := c.Query("key")
	value := c.Query("value")
	a.cache.Set(ctx, key, value, 5*time.Minute)
	c.JSON(200, gin.H{"status": "cached"})
}

func (a *App) getCache(c *gin.Context) {
	ctx := c.Request.Context()
	key := c.Param("key")
	value, _ := a.cache.Get(ctx, key)
	c.JSON(200, gin.H{"value": value})
}

func (a *App) acquireLock(c *gin.Context) {
	ctx := c.Request.Context()
	lockID := uuid.New().String()
	success, err := a.redlock.Lock(ctx, "resource1", lockID, 10*time.Second)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	if success {
		c.JSON(200, gin.H{"lock_id": lockID, "status": "acquired"})
	} else {
		c.JSON(423, gin.H{"status": "locked"})
	}
}

func (a *App) releaseLock(c *gin.Context) {
	ctx := c.Request.Context()
	lockID := c.Query("lock_id")
	a.redlock.Unlock(ctx, "resource1", lockID)
	c.JSON(200, gin.H{"status": "released"})
}

func (a *App) publishMessage(c *gin.Context) {
	ctx := c.Request.Context()
	channel := c.Query("channel")
	message := c.Query("message")
	a.pubsub.Publish(ctx, channel, message)
	c.JSON(200, gin.H{"status": "published"})
}

func (a *App) rateLimitedHandler(c *gin.Context) {
	ctx := c.Request.Context()
	ip := c.ClientIP()
	if !a.ratelimit.Allow(ctx, ip, 5, time.Minute) { // 5 requests/minute
		c.JSON(429, gin.H{"error": "rate limit exceeded"})
		return
	}
	c.JSON(200, gin.H{"status": "allowed"})
}

func (a *App) createSession(c *gin.Context) {
	ctx := c.Request.Context()
	sessionID := uuid.New().String()
	userID := c.Query("user_id")
	a.session.Set(ctx, sessionID, userID, 30*time.Minute)
	c.JSON(200, gin.H{"session_id": sessionID})
}

func (a *App) getSession(c *gin.Context) {
	ctx := c.Request.Context()
	sessionID := c.Param("id")
	userID, _ := a.session.Get(ctx, sessionID)
	c.JSON(200, gin.H{"user_id": userID})
}

func (a *App) enqueueJob(c *gin.Context) {
	ctx := c.Request.Context()
	jobType := c.Query("type")
	payload := c.Query("payload")
	a.queue.Enqueue(ctx, jobType, payload)
	c.JSON(200, gin.H{"status": "enqueued"})
}

func (a *App) getLeaderboard(c *gin.Context) {
	ctx := c.Request.Context()
	top, _ := a.leaderboard.GetTop(ctx, "game_scores", 10)
	c.JSON(200, gin.H{"leaderboard": top})
}

func (a *App) updateLeaderboard(c *gin.Context) {
	ctx := c.Request.Context()
	player := c.Query("player")
	score, _ := c.GetQuery("score")
	a.leaderboard.UpdateScore(ctx, "game_scores", player, score)
	c.JSON(200, gin.H{"status": "updated"})
}

func (a *App) produceStream(c *gin.Context) {
	ctx := c.Request.Context()
	stream := c.Query("stream")
	event := c.Query("event")
	data := c.Query("data")
	a.stream.Produce(ctx, stream, event, data)
	c.JSON(200, gin.H{"status": "produced"})
}

func (a *App) consumeStream(c *gin.Context) {
	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")
	c.Writer.Header().Set("Access-Control-Allow-Origin", "*")

	streamName := c.DefaultQuery("stream", "events")
	ctx := c.Request.Context()
	lastID := "$"

	for {
		select {
		case <-ctx.Done():
			log.Println("Client disconnected")
			return
		default:
		}

		// Block for up to 30 seconds waiting for a message
		streams, err := a.stream.Consume(ctx, streamName, lastID, 30*time.Second)

		if err != nil {
			// The go-redis client uses redis.Nil to indicate a timeout on a blocking command.
			// In this case, redisClient is the alias for "github.com/go-redis/redis/v8".
			if err == redisClient.Nil {
				// Timeout (no message in 30s) – send heartbeat to keep connection alive
				// This prevents the client or any intermediate proxies from closing the connection.
				c.SSEvent("ping", "keep-alive")
				c.Writer.Flush()
				continue
			}
			log.Printf("Redis error: %v", err)
			time.Sleep(time.Second)
			continue
		}

		// Process the message(s)
		for _, msg := range streams[0].Messages {
			lastID = msg.ID // move forward

			event := msg.Values["event"].(string)
			data := msg.Values["data"].(string)

			// Send as SSE event
			c.SSEvent(event, data)
			c.Writer.Flush() // critical: push to client immediately
		}
	}	
}

// pub sub
func (a *App) subscribeEndpoint(c *gin.Context) {
	
	channel := c.Query("channel")
	if channel == "" {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "missing 'channel' query parameter"})
		return
	}

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")
	c.Writer.Header().Set("Access-Control-Allow-Origin", "*") 

	ctx := c.Request.Context()
	pubsub := a.pubsub.Subscribe(ctx, channel)
	defer pubsub.Close()

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	// Start a goroutine to handle periodic pings
	done := make(chan bool)
	go func() {
		for {
			select {
			case <-ticker.C:
				// Send SSE comment (ignored by clients but keeps connection alive)
				fmt.Fprintf(c.Writer, ":%s\n\n", "ping")
				c.Writer.Flush()
			case <-done:
				return
			}
		}
	}()

	// Listen for messages
	for {
		select {
		case <-ctx.Done():
			// Client disconnected
			close(done)
			return
		case msg := <-pubsub.Channel():
			// Format as SSE data message
			fmt.Fprintf(c.Writer, "data: %s\n\n", msg.Payload)
			c.Writer.Flush()
		}
	}

}
