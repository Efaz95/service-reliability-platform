from __future__ import annotations

import os
import random
import time

from producers.shared.kafka_client import KafkaEventPublisher
from producers.shared.event_schema import build_deploy_event

TARGET_SERVICES = ["api-gateway", "auth", "payments", "search"]


def main():
    region = os.getenv("REGION", "us-east-1")
    topic = os.getenv("KAFKA_TOPIC_DEPLOYS", "deploy-events")
    interval_sec = int(os.getenv("DEPLOY_INTERVAL_SEC", "300"))  # default: 5 minutes

    publisher = KafkaEventPublisher()

    while True:
        target = random.choice(TARGET_SERVICES)
        version = f"v{random.randint(1,5)}.{random.randint(0,9)}.{random.randint(0,9)}"
        action = "deploy_completed"  # keep it simple for now

        event = build_deploy_event(
            region=region,
            target_service=target,  # type: ignore[arg-type]
            action=action,
            version=version,
        )

        payload = event.to_kafka_dict()
        publisher.publish(topic, payload, key=payload["event_id"])

        time.sleep(interval_sec)


if __name__ == "__main__":
    main()
