from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any, Dict, Optional

from kafka import KafkaProducer


@dataclass(frozen=True)
class KafkaConfig:
    """Kafka producer configuration. All values configurable via environment."""
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    client_id: str = os.getenv("KAFKA_CLIENT_ID", "reliability-producers")
    acks: str = os.getenv("KAFKA_ACKS", "all")
    retries: int = int(os.getenv("KAFKA_RETRIES", "5"))
    linger_ms: int = int(os.getenv("KAFKA_LINGER_MS", "5"))
    compression_type: Optional[str] = os.getenv("KAFKA_COMPRESSION", None)


class KafkaEventPublisher:
    """
    Thin wrapper around KafkaProducer.
    Keeps JSON encoding, retries, and config consistent across services.
    """

    def __init__(self, config: Optional[KafkaConfig] = None):
        self.config = config or KafkaConfig()
        self._producer: Optional[KafkaProducer] = None

    def connect(self) -> None:
        """Create the Kafka producer connection (lazy initialization)."""
        if self._producer is not None:
            return

        self._producer = KafkaProducer(
            bootstrap_servers=self.config.bootstrap_servers.split(","),
            client_id=self.config.client_id,
            acks=self.config.acks,
            retries=self.config.retries,
            linger_ms=self.config.linger_ms,
            compression_type=self.config.compression_type,
            value_serializer=lambda v: json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        )

    def publish(self, topic: str, event: Dict[str, Any], key: Optional[str] = None) -> None:
        """Publish a single event and flush immediately."""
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
