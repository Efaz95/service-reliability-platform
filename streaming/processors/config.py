import os

# Kafka inside Docker network (NOT localhost)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
KAFKA_TOPIC_EVENTS = os.getenv("KAFKA_TOPIC_EVENTS", "service-events")

# Storage paths (mounted volume)
BRONZE_PATH = os.getenv("BRONZE_PATH", "/data/bronze/service_events")
SILVER_PATH = os.getenv("SILVER_PATH", "/data/silver/service_metrics")

# Checkpoints (Spark recovery)
BRONZE_CHECKPOINT = os.getenv("BRONZE_CHECKPOINT", "/data/checkpoints/bronze_service_events")
SILVER_CHECKPOINT = os.getenv("SILVER_CHECKPOINT", "/data/checkpoints/silver_service_metrics")

# Streaming behavior 
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "5 minutes")
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "5 minutes")
SLIDE_DURATION = os.getenv("SLIDE_DURATION", "10 seconds")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")
