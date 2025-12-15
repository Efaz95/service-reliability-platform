from __future__ import annotations

import os
import random
from uuid import uuid4

from producers.shared.base_producer import BaseProducer, ProducerTuning, should_error, simulated_latency_ms
from producers.shared.event_schema import build_http_event


PAYMENTS_ENDPOINTS = [
    "/api/v1/payments/charge",
    "/api/v1/payments/refund",
    "/api/v1/payments/methods",
]


class PaymentsProducer(BaseProducer):
    def build_event(self):
        is_error = should_error(self.tuning.error_rate)

        endpoint = random.choice(PAYMENTS_ENDPOINTS)
        # payments is mostly POST (actions)
        method = "POST" if endpoint in ["/api/v1/payments/charge", "/api/v1/payments/refund"] else "GET"

        # Status code behavior:
        # - mostly 200s
        # - errors are mostly 500/502/503 (downstream provider, db, etc.)
        if not is_error:
            status_code = 200
            error_message = None
        else:
            status_code = random.choices([500, 502, 503, 504], weights=[45, 25, 20, 10], k=1)[0]
            error_message = f"payments_error_{status_code}"

        latency = simulated_latency_ms(self.tuning.avg_latency_ms, self.tuning.jitter_ms)

        # payments errors are often slower (timeouts/retries)
        if status_code >= 500:
            latency = int(latency * random.uniform(1.8, 3.5))

        amount_cents = random.randint(199, 25000)

        return build_http_event(
            service="payments",
            region=self.region,
            endpoint=endpoint,
            method=method,  # type: ignore[arg-type]
            status_code=status_code,
            latency_ms=latency,
            error_message=error_message,
            metadata={
                "user_id": f"user-{random.randint(1, 20000)}",
                "trace_id": f"trace-{uuid4().hex}",
                "payment_id": f"pay_{uuid4().hex[:12]}",
                "amount_cents": amount_cents,
                "currency": "USD",
            },
        )


def main():
    region = os.getenv("REGION", "us-east-1")
    topic = os.getenv("KAFKA_TOPIC_EVENTS", "service-events")

    tuning = ProducerTuning(
        rate_per_sec=float(os.getenv("RATE_PER_SEC", "10")),
        error_rate=float(os.getenv("ERROR_RATE", "0.002")),
        avg_latency_ms=int(os.getenv("AVG_LATENCY_MS", "200")),
        jitter_ms=int(os.getenv("JITTER_MS", "50")),
    )

    producer = PaymentsProducer(
        service_name="payments",
        region=region,
        topic=topic,
        tuning=tuning,
    )
    producer.run_forever()


if __name__ == "__main__":
    main()
