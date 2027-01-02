"""FraudGuard's T07 Kafka-to-Spark parsing and quarantine pipeline."""

import sys

CONTRACT_VERSION = "0.2-draft"
SPARK_VERSION = "3.5.5"
KAFKA_CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
MINIMUM_PYTHON = (3, 8)


def require_supported_python(version_info):
    """Fail before importing modules that require an unsupported Python runtime."""
    actual = tuple(version_info[:2])
    if actual < MINIMUM_PYTHON:
        raise RuntimeError(
            "FraudGuard requires Python >=3.8; found "
            f"{actual[0]}.{actual[1]}. Use the same supported Python runtime "
            "for the Spark driver and workers."
        )
    return actual


require_supported_python(sys.version_info)