from __future__ import annotations

import os
from dataclasses import dataclass
from urllib.parse import quote


@dataclass(frozen=True)
class Settings:
    rabbitmq_url: str
    rabbitmq_http_url: str
    rabbitmq_user: str
    rabbitmq_password: str
    lab_group: str
    lab_number: str

    @property
    def fanout_exchange(self) -> str:
        return f"{self.lab_group}.{self.lab_number}.fanout"

    @property
    def direct_exchange(self) -> str:
        return f"{self.lab_group}.{self.lab_number}.direct"

    @property
    def topic_exchange(self) -> str:
        return f"{self.lab_group}.{self.lab_number}.topic"

    @property
    def headers_exchange(self) -> str:
        return f"{self.lab_group}.{self.lab_number}.headers"

    @property
    def queue_name(self) -> str:
        return f"queue.{self.lab_group}.{self.lab_number}"

    @property
    def queue_url(self) -> str:
        return f"{self.rabbitmq_http_url}/api/queues/%2F/{quote(self.queue_name, safe='')}"

    @property
    def direct_routing_key(self) -> str:
        return f"{self.lab_group}.{self.lab_number}.routing.key"

    @property
    def topic_routing_key(self) -> str:
        return f"{self.lab_group}.anything.routing.key"

    @property
    def headers(self) -> dict[str, str]:
        return {"group": self.lab_group, "number": self.lab_number}


def get_settings() -> Settings:
    return Settings(
        rabbitmq_url=os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),
        rabbitmq_http_url=os.getenv("RABBITMQ_HTTP_URL", "http://localhost:15672"),
        rabbitmq_user=os.getenv("RABBITMQ_USER", "guest"),
        rabbitmq_password=os.getenv("RABBITMQ_PASSWORD", "guest"),
        lab_group=os.getenv("LAB_GROUP", "group"),
        lab_number=os.getenv("LAB_NUMBER", "1"),
    )
