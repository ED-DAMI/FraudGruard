from pyspark.sql import DataFrame, SparkSession

from .config import StreamConfig
from .schema import KAFKA_SOURCE_SCHEMA


def build_kafka_stream(spark: SparkSession, config: StreamConfig) -> DataFrame:
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", config.topic)
        .option("startingOffsets", config.starting_offsets)
        .option("failOnDataLoss", "true")
        .option("includeHeaders", "false")
        .load()
    )
    expected_fields = {field.name: field.dataType for field in KAFKA_SOURCE_SCHEMA.fields}
    actual_fields = {field.name: field.dataType for field in source.schema.fields}
    if any(actual_fields.get(name) != data_type for name, data_type in expected_fields.items()):
        raise RuntimeError(
            "Spark Kafka source schema does not match the documented transport schema: "
            + source.schema.simpleString()
        )
    return source
