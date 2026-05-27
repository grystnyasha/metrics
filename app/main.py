from __future__ import annotations

import asyncio
import random
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response

from .config import get_settings
from .metrics import HTTP_LATENCY, HTTP_REQUESTS, INFLIGHT_REQUESTS, PUBLISH_LATENCY, metrics_response
from .rabbitmq import RabbitMQService
from .schemas import PublishRequest, PublishedResponse, ReceivedMessage

settings = get_settings()
service = RabbitMQService(settings)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await service.start()
    yield
    await service.stop()


app = FastAPI(title="RabbitMQ Observability Lab", lifespan=lifespan)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    INFLIGHT_REQUESTS.inc()
    status_code = 500
    endpoint = request.url.path
    try:
        response = await call_next(request)
        status_code = response.status_code
        endpoint = getattr(getattr(request.scope.get("route"), "path", None), "strip", lambda *_: request.url.path)()
        return response
    except Exception:
        status_code = 500
        raise
    finally:
        duration = time.perf_counter() - start
        HTTP_REQUESTS.labels(method=request.method, endpoint=endpoint, status=str(status_code)).inc()
        HTTP_LATENCY.labels(method=request.method, endpoint=endpoint).observe(duration)
        INFLIGHT_REQUESTS.dec()


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/messages", response_model=list[ReceivedMessage])
async def messages() -> list[ReceivedMessage]:
    return [ReceivedMessage(**item) for item in service.received_messages]


@app.post("/messages/clear")
async def clear_messages() -> dict[str, str]:
    service.received_messages.clear()
    return {"status": "cleared"}


async def _publish_one(payload: PublishRequest) -> PublishedResponse:
    exchange_name = getattr(settings, f"{payload.exchange_type}_exchange")
    if payload.exchange_type == "fanout":
        routing_key_used = ""
        headers_used = None
    elif payload.exchange_type == "direct":
        routing_key_used = payload.routing_key or settings.direct_routing_key
        headers_used = None
    elif payload.exchange_type == "topic":
        routing_key_used = payload.routing_key or settings.topic_routing_key
        headers_used = None
    else:
        routing_key_used = ""
        headers_used = payload.headers or settings.headers

    body = {
        "message": payload.message,
        "exchange_type": payload.exchange_type,
        "routing_key": routing_key_used,
        "headers": headers_used,
    }

    started = time.perf_counter()
    await service.publish(
        {
            "exchange_name": exchange_name,
            "exchange_type": payload.exchange_type,
            "routing_key_used": routing_key_used,
            "headers_used": headers_used,
            "message": payload.message,
        }
    )
    PUBLISH_LATENCY.labels(exchange_type=payload.exchange_type).observe(time.perf_counter() - started)
    return PublishedResponse(
        exchange_name=exchange_name,
        exchange_type=payload.exchange_type,
        routing_key_used=routing_key_used,
        headers_used=headers_used,
        message=payload.message,
    )


@app.post("/publish", response_model=PublishedResponse)
async def publish(payload: PublishRequest) -> PublishedResponse:
    return await _publish_one(payload)


@app.post("/demo")
async def demo() -> dict[str, Any]:
    examples = [
        PublishRequest(exchange_type="fanout", message="fanout message"),
        PublishRequest(exchange_type="direct", message="direct match message"),
        PublishRequest(exchange_type="direct", message="direct mismatch message", routing_key="wrong.routing.key"),
        PublishRequest(exchange_type="topic", message="topic match message"),
        PublishRequest(exchange_type="topic", message="topic mismatch message", routing_key="other.value.key"),
        PublishRequest(exchange_type="headers", message="headers match message"),
        PublishRequest(exchange_type="headers", message="headers mismatch message", headers={"group": settings.lab_group, "number": "999"}),
    ]
    results = []
    for item in examples:
        results.append((await _publish_one(item)).model_dump())
        await asyncio.sleep(random.uniform(0.05, 0.2))
    return {"published": results}


@app.get("/metrics")
async def metrics() -> Response:
    body, content_type = metrics_response()
    return Response(content=body, media_type=content_type)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=False)
