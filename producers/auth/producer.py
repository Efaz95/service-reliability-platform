from __future__ import annotations

import os
import random
from uuid import uuid4

from producers.shared.base_producer import BaseProducer, ProducerTuning, should_error, simulated_latency_ms
from producers.shared.event_schema import build_http_event


AUTH_ENDPOINTS = [
    "/api/v1/login",
    "/api/v1/logout",
    "/api/v1/refresh",
    "/api/v1/me",
]


class AuthProducer(BaseProducer):
    def build_event(self):
        # Normal behavior: mostly 200s, occasional 401, rare 500
        is_error = should_error(self.tuning.error_rate)

        endpoint = random.choice(AUTH_ENDPOINTS)
        method = "POST" if endpoint in ["/api/v1/login", "/api/v1/refresh"] else "GET"

        if not is_error:
            status_code = 200
            error_message = None
        else:
            # For auth, common "error" is 401 (bad password / brute force)
            status_code = random.choices([401, 403, 500], weights=[80, 10, 10], k=1)[0]
            error_message = f"auth_error_{status_code}"

        latency = simulated_latency_ms(self.tuning.avg_latency_ms, self.tuning.jitter_ms)

        # auth errors can still be fast, but server errors tend to be slower
        if status_code >= 500:
            latency = int(latency * random.uniform(1.5, 2.5))

        return build_http_event(
            service="auth",
            region=self.region,
            endpoint=endpoint,
            method=method,  # type: ignore[arg-type]
            status_code=status_code,
            latency_ms=latency,
            error_message=error_message,
            metadata={
                "user_id": f"user-{random.randint(1, 20000)}",
                "trace_id": f"trace-{uuid4().hex}",
                # useful later for "auth attack" demo scripts
                "ip": f"192.168.{random.randint(0,255)}.{random.randint(1,254)}",
            },
        )


def main():
    region = os.getenv("REGION", "us-east-1")
    topic = os.getenv("KAFKA_TOPIC_EVENTS", "service-events")

    tuning = ProducerTuning(
        rate_per_sec=float(os.getenv("RATE_PER_SEC", "20")),
        error_rate=float(os.getenv("ERROR_RATE", "0.005")),
        avg_latency_ms=int(os.getenv("AVG_LATENCY_MS", "30")),
        jitter_ms=int(os.getenv("JITTER_MS", "15")),
    )

    producer = AuthProducer(
        service_name="auth",
        region=region,
        topic=topic,
        tuning=tuning,
    )
    producer.run_forever()


if __name__ == "__main__":
    main()
