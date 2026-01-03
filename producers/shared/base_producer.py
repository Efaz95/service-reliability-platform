from __future__ import annotations

import random
import signal
import time
from dataclasses import dataclass
from typing import Callable, Optional

from producers.shared.kafka_client import KafkaEventPublisher
from producers.shared.event_schema import Event


@dataclass
class ProducerTuning:
    """
    Controls the "personality" of a service.

    rate_per_sec: how many events per second
    error_rate: fraction of events that are errors (0.01 = 1%)
    avg_latency_ms: average latency we simulate
    jitter_ms: how much latency wiggles around
    """
    rate_per_sec: float
    error_rate: float
    avg_latency_ms: int
    jitter_ms: int = 20


class BaseProducer:
    """
    Base class for all service producers.

    It runs forever:
    - generates events at a target rate
    - occasionally emits errors based on error_rate
    - publishes to Kafka topic (later, when Kafka is up)

    Why a base class?
    - same pacing logic everywhere
    - same shutdown behavior everywhere
    - same publish behavior everywhere
    """

    def __init__(
        self,
        *,
        service_name: str,
        region: str,
        topic: str,
        tuning: ProducerTuning,
        publisher: Optional[KafkaEventPublisher] = None,
    ):
        self.service_name = service_name
        self.region = region
        self.topic = topic
        self.tuning = tuning
        self.publisher = publisher or KafkaEventPublisher()
        self._running = True

        # Graceful shutdown on Ctrl+C or docker stop
        signal.signal(signal.SIGINT, self._handle_stop_signal)
        signal.signal(signal.SIGTERM, self._handle_stop_signal)

    def _handle_stop_signal(self, signum, frame) -> None:  # type: ignore[no-untyped-def]
        self._running = False

    def build_event(self) -> Event:
        """Generate a single event. Must be implemented by subclasses."""
        raise NotImplementedError

    def run_forever(self) -> None:
        """Main loop. Maintains target rate_per_sec."""
        interval = 1.0 / self.tuning.rate_per_sec if self.tuning.rate_per_sec > 0 else 0.0

        while self._running:
            start = time.perf_counter()

            event_obj = self.build_event()
            event_dict = event_obj.to_kafka_dict()
            key = event_dict.get("event_id")

            self.publisher.publish(self.topic, event_dict, key=key)

            # Sleep to maintain target rate
            elapsed = time.perf_counter() - start
            sleep_for = max(0.0, interval - elapsed)
            time.sleep(sleep_for)

        self.publisher.close()


# Utility helpers (used by service producers)

def should_error(error_rate: float) -> bool:
    """Return True with probability = error_rate."""
    return random.random() < max(0.0, min(1.0, error_rate))


def simulated_latency_ms(avg_latency_ms: int, jitter_ms: int) -> int:
    """Generate latency with Gaussian jitter around the average."""
    base = max(1, avg_latency_ms)
    jitter = max(0, jitter_ms)
    return max(1, int(random.gauss(mu=base, sigma=jitter)))
