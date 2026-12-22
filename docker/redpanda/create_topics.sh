#!/usr/bin/env sh
# Создаёт топики модерации. Повторный запуск не считается ошибкой.
REQUESTS_TOPIC="${KAFKA_REQUESTS_TOPIC:-moderation.requests}"
DLQ_TOPIC="${KAFKA_DLQ_TOPIC:-moderation.requests.dlq}"
docker compose exec -T redpanda rpk topic create "$REQUESTS_TOPIC" -p 3 || true
docker compose exec -T redpanda rpk topic create "$DLQ_TOPIC" -p 1 || true
