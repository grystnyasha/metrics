# RabbitMQ observability lab на Python

Это готовая версия лабораторной работы с Prometheus, Grafana и Alertmanager.

## Что входит

- Python-приложение на FastAPI с кастомными метриками
- RabbitMQ с включённым Prometheus endpoint
- Prometheus для сбора метрик
- Grafana с тремя готовыми дашбордами
- Alertmanager с доставкой алертов через SMTP в MailHog

## Как запустить

1. Откройте папку проекта в PyCharm.
2. При необходимости создайте файл `.env` по примеру `.env.example`.
3. Запустите:
   ```bash
   docker compose up -d --build
   ```

## Доступы

- Приложение: http://localhost:8000
- Метрики приложения: http://localhost:8000/metrics
- RabbitMQ UI: http://localhost:15672
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000
- Alertmanager: http://localhost:9093
- MailHog: http://localhost:8025

## Логин и пароль

RabbitMQ:
- login: `guest`
- password: `guest`

Grafana:
- login: `admin`
- password: `admin`

## Что уже настроено для зачёта

- есть Counter-метрика: `lab_http_requests_total`, `lab_messages_published_total`, `lab_messages_consumed_total`
- есть метрики другого типа: `lab_http_request_duration_seconds`, `lab_message_publish_duration_seconds`, `lab_http_inflight_requests`
- у Counter-метрики есть лейблы `method`, `endpoint`, `status` и `exchange_type`
- Prometheus собирает метрики и с приложения, и с RabbitMQ
- есть 3 дашборда Grafana:
  - App Overview
  - RabbitMQ Overview
  - Alerts and Reliability
- есть 3 алерта:
  - HighErrorRate
  - HighRequestLatency
  - RabbitMQQueueBacklogHigh
- Alertmanager отправляет письма в MailHog по SMTP

## Полезные запросы

- демо-публикация сообщений:
  ```bash
  curl -X POST http://localhost:8000/demo
  ```

- публикация одного сообщения:
  ```bash
  curl -X POST http://localhost:8000/publish     -H "Content-Type: application/json"     -d '{"exchange_type":"direct","message":"hello","routing_key":"group.1.routing.key"}'
  ```
