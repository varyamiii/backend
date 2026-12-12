#!/usr/bin/env sh
# Создаёт топики модерации. Повторный запуск не считается ошибкой.
docker compose exec -T redpanda rpk topic create moderation.requests -p 3 || true
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1 || true
