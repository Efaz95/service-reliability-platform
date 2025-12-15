from __future__ import annotations

import os
import random
from uuid import uuid4

from producers.shared.base_producer import BaseProducer, ProducerTuning, should_error, simulated_latency_ms
from producers.shared.event_schema import build_http_event


API_GATEWAY_ENDPOINTS = [
    "/api/v1/users",
    "/api/v1/users/{id}",
    "/api/v1/login",
    "/api/v1/logout",
    "/api/v1/search?q=shoes",
    "/api/v1/payments",
    "/health",
]

HTTP_METHODS = ["GET", "POST", "PUT", "DELETE"]


def random_endpoint() -> str:
    ep = random.choice(API_GATEWAY_ENDPOINTS)
    if "{id}" in ep:
        ep = ep.replace("{id}", str(random.randint(1, 5000)))
    return ep


class ApiGatewayProducer(BaseProducer):
    def build_event(self):
        is_error = should_error(self.tuning.error_rate)

        endpoint = random_endpoint()
        method = random.choice(HTTP_METHODS)

        # Simple status behavior:
        # - mostly 200s
        # - errors as 500s (gateway errors) sometimes 429 (rate limited)
        if not is_error:
            status_code = 200
            error_message = None
        else:
            status_code = random.choices([500, 502, 503, 429], weights=[50, 20, 20, 10], k=1)[0]
            error_message = f"gateway_error_{status_code}"

        latency = simulated_latency_ms(self.tuning.avg_latency_ms, self.tuning.jitter_ms)

        # For realism: errors tend to be slower
        if status_code >= 400:
            latency = int(latency * random.uniform(1.5, 3.0))

        return build_http_event(
            service="api-gateway",
            region=self.region,
            endpoint=endpoint,
            method=method,  # type: ignore[arg-type]
            status_code=status_code,
            latency_ms=latency,
            error_message=error_message,
            metadata={
                "user_id": f"user-{random.randint(1, 20000)}",
                "trace_id": f"trace-{uuid4().hex}",
            },
        )


def main():
    region = os.getenv("REGION", "us-east-1")
    topic = os.getenv("KAFKA_TOPIC_EVENTS", "service-events")

    # Tuning defaults (match blueprint)
    tuning = ProducerTuning(
        rate_per_sec=float(os.getenv("RATE_PER_SEC", "100")),
        error_rate=float(os.getenv("ERROR_RATE", "0.01")),
        avg_latency_ms=int(os.getenv("AVG_LATENCY_MS", "50")),
        jitter_ms=int(os.getenv("JITTER_MS", "20")),
    )

    producer = ApiGatewayProducer(
        service_name="api-gateway",
        region=region,
        topic=topic,
        tuning=tuning,
    )
    producer.run_forever()


if __name__ == "__main__":
    main()
