from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Literal, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, ConfigDict


Region = Literal["us-east-1", "us-west-1"]
Service = Literal["api-gateway", "auth", "payments", "search", "deploy"]
EventType = Literal["http_request", "deploy"]
HttpMethod = Literal["GET", "POST", "PUT", "DELETE"]


class Event(BaseModel):
    """
    One unified event schema for ALL producers.

    - Spark wants a consistent schema so one streaming job can parse everything.
    - `event_id` helps to deduplicate (Kafka retries, producer retries).
    - `event_time` lets Spark do windowing + watermarking correctly (event-time processing).
    """

    model_config = ConfigDict(extra="allow")  # allow future fields without breaking parsing

    event_id: UUID = Field(default_factory=uuid4, description="Deduplication key")
    event_time: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event time in UTC (used for windows + watermark)",
    )

    service: Service
    region: Region
    event_type: EventType

    # Request-ish fields (mostly for http_request)
    endpoint: Optional[str] = None
    method: Optional[HttpMethod] = None
    status_code: Optional[int] = None
    latency_ms: Optional[int] = None
    error_message: Optional[str] = None

    # Extra flexible context (trace_id, user_id, deploy_version, etc.)
    metadata: Dict[str, Any] = Field(default_factory=dict)

    def to_kafka_dict(self) -> Dict[str, Any]:
        """
        Return JSON-safe dict for Kafka.
        - UUID -> string
        - datetime -> ISO8601 string
        """
        d = self.model_dump()
        d["event_id"] = str(d["event_id"])
        # Use ISO format with Z suffix if possible
        dt: datetime = d["event_time"]
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        d["event_time"] = dt.isoformat().replace("+00:00", "Z")
        return d


def build_http_event(
    *,
    service: Service,
    region: Region,
    endpoint: str,
    method: HttpMethod,
    status_code: int,
    latency_ms: int,
    error_message: Optional[str] = None,
    metadata: Optional[Dict[str, Any]] = None,
) -> Event:
    return Event(
        service=service,
        region=region,
        event_type="http_request",
        endpoint=endpoint,
        method=method,
        status_code=status_code,
        latency_ms=latency_ms,
        error_message=error_message,
        metadata=metadata or {},
    )


def build_deploy_event(
    *,
    region: Region,
    target_service: Literal["api-gateway", "auth", "payments", "search"],
    action: Literal["deploy_started", "deploy_completed", "rollback_started", "rollback_completed"],
    version: str,
    metadata: Optional[Dict[str, Any]] = None,
) -> Event:
    # deploy events don't naturally have endpoint/method/status/latency.
    # We keep the unified schema, but put deploy-specific info in metadata.
    base = metadata or {}
    base.update({"target_service": target_service, "action": action, "version": version})

    return Event(
        service="deploy",
        region=region,
        event_type="deploy",
        metadata=base,
    )
