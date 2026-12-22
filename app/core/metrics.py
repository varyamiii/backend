"""Метрики API для Prometheus."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "HTTP-запросы по методу, шаблону пути и коду ответа",
    ["method", "path", "status"],
)
# Бакеты подобраны под две ветки /simple_predict: попадание в кэш отвечает за
# миллисекунды, поэтому границы частые до 100 мс, промах кэша ждёт модель до
# 6 секунд, поэтому дальше шаг в секунды до 10 с, чтобы видеть хвост и таймауты.
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "Длительность HTTP-запроса",
    ["method", "path"],
    buckets=(
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        1.5,
        2.0,
        3.0,
        4.0,
        5.0,
        6.0,
        8.0,
        10.0,
    ),
)
HTTP_IN_FLIGHT_REQUESTS = Gauge(
    "http_in_flight_requests",
    "HTTP-запросы, которые обрабатываются прямо сейчас",
)
MODEL_PREDICTIONS_TOTAL = Counter(
    "model_predictions_total",
    "Итоги вызовов модели",
    ["result"],
)
MODEL_PREDICTION_DURATION_SECONDS = Histogram(
    "model_prediction_duration_seconds",
    "Длительность вызова модели",
    buckets=(0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 1.0, 2.0, 3.0, 4.0, 6.0, 8.0),
)
CACHE_REQUESTS_TOTAL = Counter(
    "cache_requests_total",
    "Обращения к кэшу предсказаний в Redis",
    ["result"],
)
MODEL_IN_FLIGHT = Gauge(
    "model_in_flight",
    "Вызовы модели, выполняющиеся прямо сейчас",
)
MODEL_REJECTED_TOTAL = Counter(
    "model_rejected_total",
    "Запросы, отклонённые из-за заполненной очереди к модели",
)
