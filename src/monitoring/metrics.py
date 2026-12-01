"""Metrics collection with optional Prometheus export."""

import logging
from typing import Dict, Any
from datetime import datetime, timezone
from collections import defaultdict

logger = logging.getLogger(__name__)

try:
    import prometheus_client  # noqa: F401
    _PROMETHEUS_AVAILABLE = True
except ImportError:
    _PROMETHEUS_AVAILABLE = False


class MetricsCollector:
    """Collects and manages application metrics in-memory."""

    def __init__(self, namespace: str = "bq2pg"):
        self.namespace = namespace
        self.custom_metrics: Dict[str, Any] = defaultdict(float)
        self.start_time = datetime.now(timezone.utc)
        self.extracted_count = 0
        self.loaded_count = 0
        self.failed_count = 0
        self.circuit_breaker_state = "closed"
        self.pool_connections = 0

    def record_extraction(self, record_count: int, duration_seconds: float) -> None:
        self.extracted_count += record_count
        logger.info(f"Extracted {record_count} records in {duration_seconds:.2f}s")

    def record_load(
        self, record_count: int, duration_seconds: float, failed: int = 0
    ) -> None:
        self.loaded_count += record_count - failed
        self.failed_count += failed
        logger.info(
            f"Loaded {record_count - failed}/{record_count} records in {duration_seconds:.2f}s"
        )

    def record_batch(self, batch_size: int) -> None:
        self.increment_custom_metric("batches_processed", 1)
        self.set_custom_metric("last_batch_size", batch_size)

    def record_pipeline_duration(self, duration_seconds: float) -> None:
        self.set_custom_metric("last_pipeline_duration_seconds", duration_seconds)

    def set_pool_connections(self, count: int) -> None:
        self.pool_connections = count

    def set_circuit_breaker_state(self, state: str) -> None:
        self.circuit_breaker_state = state

    def set_custom_metric(self, name: str, value: float) -> None:
        self.custom_metrics[name] = value

    def increment_custom_metric(self, name: str, amount: float = 1) -> None:
        self.custom_metrics[name] += amount

    def get_metrics_summary(self) -> Dict[str, Any]:
        uptime = (datetime.now(timezone.utc) - self.start_time).total_seconds()
        return {
            "uptime_seconds": uptime,
            "records_extracted": self.extracted_count,
            "records_loaded": self.loaded_count,
            "records_failed": self.failed_count,
            "circuit_breaker_state": self.circuit_breaker_state,
            "pool_connections": self.pool_connections,
            "custom_metrics": dict(self.custom_metrics),
        }

    def export_prometheus(self) -> bytes:
        if not _PROMETHEUS_AVAILABLE:
            return b"# Prometheus metrics disabled (prometheus_client not installed)"
        lines = [
            f"# TYPE {self.namespace}_records_extracted_total counter",
            f"{self.namespace}_records_extracted_total {self.extracted_count}",
            f"# TYPE {self.namespace}_records_loaded_total counter",
            f"{self.namespace}_records_loaded_total {self.loaded_count}",
            f"# TYPE {self.namespace}_records_failed_total counter",
            f"{self.namespace}_records_failed_total {self.failed_count}",
        ]
        for k, v in sorted(self.custom_metrics.items()):
            safe_key = "".join(c if c.isalnum() or c == "_" else "_" for c in str(k))
            if isinstance(v, (int, float)):
                lines.append(f"{self.namespace}_{safe_key} {v}")
        return ("\n".join(lines) + "\n").encode("utf-8")

    def export_json(self) -> Dict[str, Any]:
        return self.get_metrics_summary()
