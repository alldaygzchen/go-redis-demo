#!/bin/sh
# Usage: ./debug-redis.sh cache
#        ./debug-redis.sh leaderboard

case "$1" in
  cache)      docker exec -it redis_demo-redis-cache-1 redis-cli ;;
  redlock)    docker exec -it redis_demo-redis-redlock-1 redis-cli ;;
  pubsub)     docker exec -it redis_demo-redis-pubsub-1 redis-cli ;;
  ratelimit)  docker exec -it redis_demo-redis-ratelimit-1 redis-cli ;;
  session)    docker exec -it redis_demo-redis-session-1 redis-cli ;;
  queue)      docker exec -it redis_demo-redis-queue-1 redis-cli ;;
  leaderboard)docker exec -it redis_demo-redis-leaderboard-1 redis-cli ;;
  stream)     docker exec -it redis_demo-redis-stream-1 redis-cli ;;
  *) echo "Usage: $0 [cache|redlock|pubsub|ratelimit|session|queue|leaderboard|stream]" ;;
esac