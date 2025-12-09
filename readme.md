docker-compose up --build

# Caching

curl -X POST "http://localhost:8080/cache?key=user:1&value=john"
curl "http://localhost:8080/cache/user:1"

# Rate Limiting (5 req/min)

for i in {1..6}; do curl "http://localhost:8080/rate-limited"; done

# Leaderboard

curl -X POST "http://localhost:8080/leaderboard?player=alice&score=100"
curl "http://localhost:8080/leaderboard"

chmod +x debug-redis.sh
./debug-redis.sh leaderboard

bg := context.Background() is the root
When a parent is canceled, all children are automatically canceled.

background worker uses ctx := context.Background()

it is better to consider graceful shutdown-aware worker pool instead of raw goroutines
No lost work on shutdown.

websocket or sse
