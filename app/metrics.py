from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, Info, generate_latest, CONTENT_TYPE_LATEST

APP_INFO = Info("lab_app", "Application info")
HTTP_REQUESTS = Counter(
    "lab_http_requests_total",
    "HTTP requests total",
    ["method", "endpoint", "status"],
)
HTTP_LATENCY = Histogram(
    "lab_http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "endpoint"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
INFLIGHT_REQUESTS = Gauge("lab_http_inflight_requests", "In-flight HTTP requests")

PUBLISHED_MESSAGES = Counter(
    "lab_messages_published_total",
    "Messages published to RabbitMQ",
    ["exchange_type"],
)
CONSUMED_MESSAGES = Counter(
    "lab_messages_consumed_total",
    "Messages consumed from RabbitMQ",
    ["exchange_type"],
)
PUBLISH_LATENCY = Histogram(
    "lab_message_publish_duration_seconds",
    "Publishing duration to RabbitMQ",
    ["exchange_type"],
)
QUEUE_MESSAGES = Gauge(
    "lab_rabbitmq_queue_messages",
    "Queue messages from RabbitMQ management API",
    ["queue"],
)
QUEUE_READY = Gauge(
    "lab_rabbitmq_queue_ready_messages",
    "Ready messages in queue from RabbitMQ management API",
    ["queue"],
)
QUEUE_CONSUMERS = Gauge(
    "lab_rabbitmq_queue_consumers",
    "Queue consumers from RabbitMQ management API",
    ["queue"],
)
LAST_CONSUMED_AGE = Gauge(
    "lab_last_consumed_message_age_seconds",
    "Seconds since last consumed message",
)

APP_INFO.info({"service": "rabbitmq-observability-lab", "language": "python"})


def metrics_response() -> tuple[bytes, str]:
    return generate_latest(), CONTENT_TYPE_LATEST
