from .config import StreamConfig
from .kafka_source import build_kafka_stream
from .routing import start_route_queries
from .session import create_spark_session
from .validation import classify_messages


def run_streaming_job(config: StreamConfig) -> None:
    config.validate()
    spark = create_spark_session(include_kafka=True)
    queries = ()
    try:
        source = build_kafka_stream(spark, config)
        valid_rows, quarantine_rows = classify_messages(
            source, event_time_anchor=config.event_time_anchor
        )
        queries = start_route_queries(valid_rows, quarantine_rows, config)
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()
