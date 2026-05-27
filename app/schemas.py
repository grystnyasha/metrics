from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

ExchangeType = Literal["fanout", "direct", "topic", "headers"]


class PublishRequest(BaseModel):
    exchange_type: ExchangeType = Field(..., description="Тип exchange")
    message: str = Field(..., min_length=1, description="Текст сообщения")
    routing_key: str | None = Field(None, description="Routing key для direct/topic")
    headers: dict[str, str] | None = Field(None, description="Заголовки для headers exchange")


class PublishedResponse(BaseModel):
    exchange_name: str
    exchange_type: ExchangeType
    routing_key_used: str | None
    headers_used: dict[str, str] | None
    message: str


class ReceivedMessage(BaseModel):
    received_at: str
    exchange: str
    routing_key: str
    body: str
    headers: dict[str, str]
