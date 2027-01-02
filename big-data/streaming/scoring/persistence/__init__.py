"""Synthetic-testable persistence contracts; no live database clients are imported."""

from .hdfs import (
    BatchStore,
    BatchWriteResult,
    HdfsPersistenceError,
    LocalFilesystemBatchStore,
    StagedBatchWriter,
    scored_transaction_envelope,
)
from .metrics import LatencyMeasurement, PipelineLatency, calculate_pipeline_latency
from .mongodb import (
    MongoAlertWriter,
    MongoWriteError,
    MongoWriteResult,
    alert_document,
    mongo_alert_id,
)

__all__ = [
    "BatchStore", "BatchWriteResult", "HdfsPersistenceError", "LatencyMeasurement",
    "LocalFilesystemBatchStore", "MongoAlertWriter", "MongoWriteError",
    "MongoWriteResult", "PipelineLatency", "StagedBatchWriter",
    "alert_document", "calculate_pipeline_latency", "mongo_alert_id",
    "scored_transaction_envelope",
]
