from __future__ import annotations

import os
import random

from producers.shared.base_producer import BaseProducer, ProducerTuning, should_error, simulated_latency_ms
from producers.shared.event_schema import build_http_event


SEARCH_ENDPOINTS = [
    "/api/v1/search?q=laptop",
    "/api/v1/search?q=phone",
]


class SearchProducer(BaseProducer):
    def build_event(self):
        is_error = should_error(self.tuning.error_rate)

        endpoint = random.choice(SEARCH_ENDPOINTS)
        method = "GET"

        if not is_error:
            status_code = 200
            error_message = None
        else:
            status_code = 500
            error_message = "search_backend_timeout"

        latency = simulated_latency_ms(self.tuning.avg_latency_ms, self.tuning.jitter_ms)

        # search slowness is often the problem
        if status_code >= 500:
            latency = int(latency * random.uniform(2.0, 4.0))

        return build_http_event(
            service="search",
            region=self.region,
            endpoint=endpoint,
            method=method,
            status_code=status_code,
            latency_ms=latency,
            error_message=error_message,
        )


def main():
    region = os.getenv("REGION", "us-east-1")
    topic = os.getenv("KAFKA_TOPIC_EVENTS", "service-events")

    tuning = ProducerTuning(
        rate_per_sec=float(os.getenv("RATE_PER_SEC", "50")),
        error_rate=float(os.getenv("ERROR_RATE", "0.003")),
        avg_latency_ms=int(os.getenv("AVG_LATENCY_MS", "100")),
        jitter_ms=int(os.getenv("JITTER_MS", "30")),
    )

    producer = SearchProducer(
        service_name="search",
        region=region,
        topic=topic,
        tuning=tuning,
    )
    producer.run_forever()


if __name__ == "__main__":
    main()
