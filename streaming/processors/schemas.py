from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, MapType
)

# This matches our unified JSON event schema
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_time", StringType(), False),  # parse into timestamp later
    StructField("service", StringType(), False),
    StructField("region", StringType(), False),
    StructField("event_type", StringType(), False),

    StructField("endpoint", StringType(), True),
    StructField("method", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("latency_ms", IntegerType(), True),
    StructField("error_message", StringType(), True),

    StructField("metadata", MapType(StringType(), StringType()), True),
])
