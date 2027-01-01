from pyspark.sql import DataFrame

from .config import StreamConfig


def _start_route(
    rows: DataFrame,
    destination: str,
    checkpoint: str,
    query_name: str,
    trigger_interval: str,
):
    writer = (
        rows.writeStream.outputMode("append")
        .queryName(query_name)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=trigger_interval)
    )
    if destination == "console":
        return (
            writer.format("console")
            .option("truncate", "false")
            .option("numRows", "3")
            .start()
        )
    path = destination[len("json:") :]
    return writer.format("json").option("path", path).start()


def start_route_queries(
    valid_rows: DataFrame,
    quarantine_rows: DataFrame,
    config: StreamConfig,
):
    """Start independent valid and quarantine queries with separate checkpoints."""
    config.validate()
    valid_query = _start_route(
        valid_rows,
        config.valid_output,
        config.valid_checkpoint_location,
        "fraudguard-valid-events",
        config.trigger_interval,
    )
    try:
        quarantine_query = _start_route(
            quarantine_rows,
            config.quarantine_output,
            config.quarantine_checkpoint_location,
            "fraudguard-quarantine-events",
            config.trigger_interval,
        )
    except Exception:
        valid_query.stop()
        raise
    return valid_query, quarantine_query
