from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any, Dict, Optional

from kafka import KafkaProducer


@dataclass(frozen=True)
class KafkaConfig:
    """
    Shared Kafka config for all producers.

    Why env vars?
    - When we run in Docker, we configure without changing code.
    - Same code works local + container, just different env values.
    """
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    client_id: str = os.getenv("KAFKA_CLIENT_ID", "reliability-producers")
    acks: str = os.getenv("KAFKA_ACKS", "all")  # "all" is safest
    retries: int = int(os.getenv("KAFKA_RETRIES", "5"))
    linger_ms: int = int(os.getenv("KAFKA_LINGER_MS", "5"))  # small batching
    compression_type: Optional[str] = os.getenv("KAFKA_COMPRESSION", None)  # e.g. "gzip"


class KafkaEventPublisher:
    """
    Thin wrapper around KafkaProducer.
    Keeps JSON encoding, retries, and config consistent across services.
    """

    def __init__(self, config: Optional[KafkaConfig] = None):
        self.config = config or KafkaConfig()
        self._producer: Optional[KafkaProducer] = None

    def connect(self) -> None:
        """
        Create the Kafka producer connection.
        We keep it lazy so importing this file doesn't require Kafka to be running.
        """
        if self._producer is not None:
            return

        self._producer = KafkaProducer(
            bootstrap_servers=self.config.bootstrap_servers.split(","),
            client_id=self.config.client_id,
            acks=self.config.acks,
            retries=self.config.retries,
            linger_ms=self.config.linger_ms,
            compression_type=self.config.compression_type,
            # Convert dict -> JSON bytes
            value_serializer=lambda v: json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
            # Convert topic key -> bytes (optional; we may use event_id later)
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        )

    def publish(self, topic: str, event: Dict[str, Any], key: Optional[str] = None) -> None:
        """
        Publish one event.
        This sends async; we flush immediately for simplicity/reliability in a demo project.
        (Later we can batch for performance if we want.)
        """
        if self._producer is None:
            self.connect()

        assert self._producer is not None  # for type checkers
        self._producer.send(topic, value=event, key=key)
        self._producer.flush()

    def close(self) -> None:
        if self._producer is not None:
            self._producer.flush()
            self._producer.close()
            self._producer = None
