from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


EVENT_SCHEMA = StructType(
    [
        StructField("contract_version", StringType(), False),
        StructField("id_transaction", StringType(), False),
        StructField("dataset_fingerprint", StringType(), False),
        StructField("source_row_number", LongType(), False),
        StructField("step", IntegerType(), False),
        StructField("event_time_utc", StringType(), True),
        StructField("event_time_mapping_id", StringType(), True),
        StructField("event_time_kind", StringType(), True),
        StructField("producer_sent_at_utc", StringType(), False),
        StructField("type", StringType(), False),
        # Keep the wire value as text until strict Decimal validation succeeds.
        StructField("amount", StringType(), False),
        StructField("nameOrig", StringType(), False),
        StructField("nameDest", StringType(), False),
    ]
)


KAFKA_SOURCE_SCHEMA = StructType(
    [
        StructField("key", BinaryType(), True),
        StructField("value", BinaryType(), True),
        StructField("topic", StringType(), False),
        StructField("partition", IntegerType(), False),
        StructField("offset", LongType(), False),
        StructField("timestamp", TimestampType(), True),
        StructField("timestampType", IntegerType(), False),
    ]
)


VALIDATION_RESULT_SCHEMA = StructType(
    [
        StructField("reason_codes", ArrayType(StringType(), containsNull=False), False),
        StructField("source_contract_version", StringType(), True),
        StructField("safe_transaction_id", StringType(), True),
    ]
)


QUARANTINE_SCHEMA = StructType(
    [
        StructField("contract_version", StringType(), False),
        StructField("quarantine_id", StringType(), False),
        StructField("source_topic", StringType(), False),
        StructField("source_partition", IntegerType(), True),
        StructField("source_offset", LongType(), True),
        StructField("kafka_record_timestamp_utc", StringType(), True),
        StructField("id_transaction", StringType(), True),
        StructField("source_contract_version", StringType(), True),
        StructField("error_code", StringType(), False),
        StructField("error_detail", StringType(), False),
        StructField("raw_value_sha256", StringType(), False),
        StructField("raw_value_bytes", LongType(), False),
        StructField("sanitized_value", StringType(), True),
        StructField("diagnostic_context", StringType(), False),
        StructField("quarantined_at_utc", StringType(), False),
    ]
)
