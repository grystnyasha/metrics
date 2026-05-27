from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone

import aio_pika
import httpx
from aio_pika import ExchangeType, IncomingMessage

from .config import Settings
from .metrics import CONSUMED_MESSAGES, LAST_CONSUMED_AGE, QUEUE_CONSUMERS, QUEUE_MESSAGES, QUEUE_READY


class RabbitMQService:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.connection: aio_pika.RobustConnection | None = None
        self.channel: aio_pika.abc.AbstractChannel | None = None
        self.stop_event = asyncio.Event()
        self.consumer_task: asyncio.Task | None = None
        self.poll_task: asyncio.Task | None = None
        self.last_consumed_at: datetime | None = None
        self.received_messages: list[dict[str, object]] = []

    async def connect(self) -> aio_pika.abc.AbstractChannel:
        while True:
            try:
                if self.connection is None or self.connection.is_closed:
                    self.connection = await aio_pika.connect_robust(self.settings.rabbitmq_url)
                if self.channel is None or self.channel.is_closed:
                    self.channel = await self.connection.channel(publisher_confirms=True)
                return self.channel
            except Exception:
                await asyncio.sleep(1.5)

    async def publish(self, payload: dict[str, object]) -> None:
        channel = await self.connect()
        exchange_name = payload["exchange_name"]
        exchange_type = payload["exchange_type"]
        exchange = await channel.declare_exchange(
            exchange_name,
            type=_exchange_type(exchange_type),
            durable=True,
        )

        routing_key = payload.get("routing_key_used") or ""
        headers = payload.get("headers_used") or {}
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        message = aio_pika.Message(
            body=body,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers=headers,
        )
        await exchange.publish(message, routing_key=routing_key)

    async def _handle_message(self, message: IncomingMessage) -> None:
        async with message.process(ignore_processed=True):
            raw_body = message.body.decode("utf-8")
            try:
                parsed = json.loads(raw_body)
                exchange_type = str(parsed.get("exchange_type", "unknown"))
                body_text = str(parsed.get("message", raw_body))
            except json.JSONDecodeError:
                exchange_type = "unknown"
                body_text = raw_body

            headers = {str(k): str(v) for k, v in (message.headers or {}).items()}
            item = {
                "received_at": datetime.now(timezone.utc).isoformat(),
                "exchange": message.exchange or "",
                "routing_key": message.routing_key or "",
                "body": body_text,
                "headers": headers,
            }
            self.received_messages.append(item)
            self.last_consumed_at = datetime.now(timezone.utc)
            CONSUMED_MESSAGES.labels(exchange_type=exchange_type).inc()
            print(
                f"[consumer] exchange={item['exchange']} routing_key={item['routing_key']} "
                f"headers={item['headers']} body={item['body']}",
                flush=True,
            )

    async def consume_forever(self) -> None:
        while not self.stop_event.is_set():
            try:
                connection = await aio_pika.connect_robust(self.settings.rabbitmq_url)
                channel = await connection.channel()
                queue = await channel.declare_queue(self.settings.queue_name, durable=True)
                await queue.consume(self._handle_message)
                print(f"[consumer] waiting for messages in {self.settings.queue_name}", flush=True)
                await self.stop_event.wait()
                await channel.close()
                await connection.close()
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(2)

    async def poll_rabbitmq_metrics_forever(self) -> None:
        auth = (self.settings.rabbitmq_user, self.settings.rabbitmq_password)
        async with httpx.AsyncClient(auth=auth, timeout=5.0) as client:
            while not self.stop_event.is_set():
                try:
                    response = await client.get(self.settings.queue_url)
                    response.raise_for_status()
                    data = response.json()
                    queue_name = self.settings.queue_name
                    QUEUE_MESSAGES.labels(queue=queue_name).set(float(data.get("messages", 0)))
                    QUEUE_READY.labels(queue=queue_name).set(float(data.get("messages_ready", 0)))
                    QUEUE_CONSUMERS.labels(queue=queue_name).set(float(data.get("consumers", 0)))
                    if self.last_consumed_at is None:
                        LAST_CONSUMED_AGE.set(0)
                    else:
                        delta = datetime.now(timezone.utc) - self.last_consumed_at
                        LAST_CONSUMED_AGE.set(delta.total_seconds())
                except Exception:
                    pass
                await asyncio.sleep(10)

    async def start(self) -> None:
        await self.connect()
        self.consumer_task = asyncio.create_task(self.consume_forever())
        self.poll_task = asyncio.create_task(self.poll_rabbitmq_metrics_forever())

    async def stop(self) -> None:
        self.stop_event.set()
        tasks = [task for task in (self.consumer_task, self.poll_task) if task is not None]
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except Exception:
                pass
        if self.channel and not self.channel.is_closed:
            await self.channel.close()
        if self.connection and not self.connection.is_closed:
            await self.connection.close()


def _exchange_type(exchange_type: str) -> ExchangeType:
    mapping: dict[str, ExchangeType] = {
        "fanout": ExchangeType.FANOUT,
        "direct": ExchangeType.DIRECT,
        "topic": ExchangeType.TOPIC,
        "headers": ExchangeType.HEADERS,
    }
    return mapping[exchange_type]
