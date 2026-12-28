"""
The five worker metrics from the proposal.

Each worker serves them on http://<worker>:8001/metrics. Prometheus finds every
replica through Docker DNS (see prometheus/prometheus.yml).
"""
import os
import socket

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server

PORT = int(os.getenv("METRICS_PORT", "8001"))
WORKER_ID = socket.gethostname()  # the container id, used in the logs
SOURCES = ("usgs", "emsc", "manual", "unknown")

REGISTRY = CollectorRegistry()

PROCESSED = Counter(
    "batches_processed_total", "Batches that were written to the database",
    ["source"], registry=REGISTRY,
)
FAILED = Counter(
    "batches_failed_total", "Failed attempts to process a batch",
    ["source"], registry=REGISTRY,
)
DURATION = Histogram(
    "batch_processing_seconds", "Time to process one batch",
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30), registry=REGISTRY,
)
ROWS_WRITTEN = Counter(
    "rows_written_total", "Quake rows inserted or updated",
    ["source"], registry=REGISTRY,
)
BUSY = Gauge(
    "worker_busy", "1 while the worker is processing a batch, otherwise 0",
    registry=REGISTRY,
)

# make the series exist from the start so graphs begin at 0 instead of "no data"
for _source in SOURCES:
    PROCESSED.labels(_source)
    FAILED.labels(_source)
    ROWS_WRITTEN.labels(_source)
BUSY.set(0)


def serve():
    """Start the /metrics page in a background thread, so it answers during a batch too."""
    start_http_server(PORT, registry=REGISTRY)
