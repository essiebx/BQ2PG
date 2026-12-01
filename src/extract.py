# src/extract.py
"""
BigQuery data extraction with native streaming, job-isolated resilience, and monitoring.
"""

from types import SimpleNamespace
from typing import Any, Dict, Iterator, List, Optional, Tuple
import pandas as pd

try:
    from google.cloud import bigquery
except ImportError:  # pragma: no cover - optional when running mocked unit tests
    bigquery = SimpleNamespace(Client=None, QueryJobConfig=None)

try:
    from google.oauth2 import service_account
except ImportError:  # pragma: no cover
    service_account = SimpleNamespace(Credentials=None)

from .app_config import config
from .utils import logger, timer
from .resilience import RetryPolicy, CircuitBreaker, DeadLetterQueue
from .monitoring import StructuredLogger, get_metrics_collector, get_tracer
from .pipeline import CheckpointManager


class BigQueryExtractor:
    """Extract data from BigQuery with job-isolated resilience patterns."""

    def __init__(
        self,
        client=None,
        retry_policy: Optional[RetryPolicy] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
        dlq: Optional[DeadLetterQueue] = None,
        checkpoint_mgr: Optional[CheckpointManager] = None,
        metrics=None,
        tracer=None,
        structured_logger: Optional[StructuredLogger] = None,
    ):
        self.client = client
        self.project_id: Optional[str] = getattr(client, "project", None)
        self.extraction_count = 0
        self.failed_extractions = 0

        self.retry_policy = retry_policy or RetryPolicy(
            max_retries=3, initial_delay=2
        )
        self.circuit_breaker = circuit_breaker or CircuitBreaker(
            failure_threshold=5, recovery_timeout=60
        )
        self.dlq = dlq or DeadLetterQueue(dlq_dir="dlq")
        self.checkpoint_mgr = checkpoint_mgr or CheckpointManager()
        self.metrics = metrics or get_metrics_collector(namespace="bq2pg")
        self.tracer = tracer or get_tracer(service_name="bq2pg_extractor")
        self.structured_logger = structured_logger or StructuredLogger(
            "extract", level="INFO"
        )

    def connect(
        self,
        credentials_info: Optional[Dict[str, Any]] = None,
        project_id: Optional[str] = None,
    ) -> bool:
        """Connect to BigQuery with circuit breaker and retry."""
        if bigquery.Client is None:
            raise ImportError(
                "google-cloud-bigquery is required to connect to BigQuery"
            )

        resolved_project = project_id or getattr(config, "GOOGLE_CLOUD_PROJECT", None)

        @self.circuit_breaker
        def _connect():
            try:
                if credentials_info:
                    creds = service_account.Credentials.from_service_account_info(
                        credentials_info
                    )
                    self.client = bigquery.Client(
                        credentials=creds,
                        project=resolved_project or credentials_info.get("project_id"),
                    )
                elif (
                    hasattr(config, "GOOGLE_APPLICATION_CREDENTIALS")
                    and config.GOOGLE_APPLICATION_CREDENTIALS
                ):
                    self.client = bigquery.Client.from_service_account_json(
                        config.GOOGLE_APPLICATION_CREDENTIALS,
                        project=resolved_project,
                    )
                else:
                    self.client = bigquery.Client(project=resolved_project)

                self.project_id = getattr(self.client, "project", resolved_project)
                self.structured_logger.info(
                    "Connected to BigQuery",
                    project_id=self.project_id or "unknown",
                    component="extract",
                )
                self.metrics.set_custom_metric("bigquery_connection_status", 1)
                return True
            except Exception as e:
                self.structured_logger.error(
                    f"BigQuery connection failed: {e}",
                    error_type=type(e).__name__,
                    component="extract",
                )
                self.metrics.set_custom_metric("bigquery_connection_status", 0)
                self.dlq.enqueue(
                    {"operation": "connect"},
                    str(e),
                    source="extract_connect",
                    retry_count=0,
                )
                raise

        try:
            return self.retry_policy.retry(_connect)
        except Exception as e:
            logger.error(
                f"[ERROR] BigQuery connection failed after retries: {e}"
            )
            return False

    def get_table_metadata(self, table_ref: str) -> Dict[str, Any]:
        """Fetch table schema and row count metadata without scanning table data."""
        if not self.client:
            self.connect()

        def _fetch():
            table = self.client.get_table(table_ref)
            return {
                "schema": list(getattr(table, "schema", []) or []),
                "num_rows": getattr(table, "num_rows", None),
                "num_bytes": getattr(table, "num_bytes", None),
            }

        return self.retry_policy.retry(_fetch)

    def _iter_row_iterator_chunks(
        self, row_iterator: Any
    ) -> Iterator[pd.DataFrame]:
        """Convert BigQuery RowIterator pages (or mocked iterables) into DataFrames."""
        if hasattr(row_iterator, "to_dataframe_iterable"):
            for df_chunk in row_iterator.to_dataframe_iterable():
                if df_chunk is not None and len(df_chunk) > 0:
                    yield df_chunk
            return

        if hasattr(row_iterator, "pages"):
            for page in row_iterator.pages:
                if hasattr(page, "to_dataframe"):
                    df_chunk = page.to_dataframe()
                else:
                    rows = [dict(row.items()) for row in page]
                    df_chunk = pd.DataFrame(rows)
                if df_chunk is not None and len(df_chunk) > 0:
                    yield df_chunk
            return

        # Fallback for simple list/generator mocks returning DataFrames
        for item in row_iterator:
            if isinstance(item, pd.DataFrame) and len(item) > 0:
                yield item

    @timer
    def extract(
        self,
        query: str,
        chunk_size: Optional[int] = None,
        job_id: Optional[str] = None,
        start_index: int = 0,
        query_parameters: Optional[List[Any]] = None,
    ) -> Iterator[Tuple[int, pd.DataFrame]]:
        """
        Extract data from BigQuery in chunks using native BigQuery pagination.
        """
        if not self.client:
            if not self.connect():
                raise RuntimeError("Failed to establish BigQuery connection")

        chunk_size = chunk_size or config.DEFAULT_CHUNK_SIZE
        checkpoint_key = f"extraction_{job_id}" if job_id else "extraction"

        with self.tracer.trace_span(
            "extract_bigquery",
            {"query_length": len(query), "chunk_size": chunk_size},
        ):
            self.structured_logger.info(
                f"Starting extraction (chunk_size: {chunk_size:,}, start_index: {start_index:,})"
            )

            try:
                @self.retry_policy
                @self.circuit_breaker
                def _start_query():
                    job_config = (
                        bigquery.QueryJobConfig(
                            query_parameters=query_parameters or []
                        )
                        if bigquery.QueryJobConfig is not None
                        else None
                    )
                    query_job = (
                        self.client.query(query, job_config=job_config)
                        if job_config is not None
                        else self.client.query(query)
                    )
                    return query_job.result(
                        page_size=chunk_size, start_index=start_index
                    )

                row_iterator = _start_query()

                for chunk_num, df_chunk in enumerate(
                    self._iter_row_iterator_chunks(row_iterator)
                ):
                    self.structured_logger.info(
                        f"Extracted chunk {chunk_num}",
                        chunk_size=len(df_chunk),
                        total_chunks=chunk_num + 1,
                    )

                    self.extraction_count += len(df_chunk)
                    self.metrics.record_extraction(len(df_chunk), 0)

                    self.checkpoint_mgr.save_checkpoint(
                        checkpoint_key,
                        {
                            "rows_extracted": self.extraction_count,
                            "offset": start_index + self.extraction_count,
                            "chunk": chunk_num,
                        },
                        metadata={
                            "timestamp": pd.Timestamp.now().isoformat(),
                            "job_id": job_id,
                        },
                    )

                    yield chunk_num, df_chunk

            except Exception as e:
                self.failed_extractions += 1
                self.structured_logger.error(
                    f"Extraction failed: {e}",
                    error_type=type(e).__name__,
                    rows_attempted=self.extraction_count,
                )
                self.metrics.increment_custom_metric("extraction_failures")
                self.dlq.enqueue(
                    {"query_snippet": query[:200], "job_id": job_id},
                    str(e),
                    source="extract",
                    retry_count=0,
                )
                raise

    def extract_table_rows(
        self,
        table_ref: str,
        chunk_size: Optional[int] = None,
        max_results: Optional[int] = None,
        job_id: Optional[str] = None,
        start_index: int = 0,
    ) -> Iterator[Tuple[int, pd.DataFrame]]:
        """
        Extract rows directly via BigQuery Tabledata list_rows (zero query scan cost).
        """
        if not self.client:
            if not self.connect():
                raise RuntimeError("Failed to establish BigQuery connection")

        chunk_size = chunk_size or config.DEFAULT_CHUNK_SIZE
        checkpoint_key = f"extraction_{job_id}" if job_id else "extraction"

        try:
            @self.retry_policy
            @self.circuit_breaker
            def _list_rows():
                return self.client.list_rows(
                    table_ref,
                    page_size=chunk_size,
                    max_results=max_results,
                    start_index=start_index,
                )

            row_iterator = _list_rows()
            for chunk_num, df_chunk in enumerate(
                self._iter_row_iterator_chunks(row_iterator)
            ):
                self.extraction_count += len(df_chunk)
                self.metrics.record_extraction(len(df_chunk), 0)
                self.checkpoint_mgr.save_checkpoint(
                    checkpoint_key,
                    {
                        "rows_extracted": self.extraction_count,
                        "offset": start_index + self.extraction_count,
                        "chunk": chunk_num,
                    },
                    metadata={
                        "timestamp": pd.Timestamp.now().isoformat(),
                        "job_id": job_id,
                    },
                )
                yield chunk_num, df_chunk
        except Exception as e:
            self.failed_extractions += 1
            self.metrics.increment_custom_metric("extraction_failures")
            self.dlq.enqueue(
                {"table_ref": table_ref, "job_id": job_id},
                str(e),
                source="extract_list_rows",
                retry_count=0,
            )
            raise

    def extract_dataframe(
        self, query: str, query_parameters: Optional[List[Any]] = None
    ) -> pd.DataFrame:
        """Extract query result as a single DataFrame."""
        if not self.client:
            if not self.connect():
                raise RuntimeError("Failed to establish BigQuery connection")

        with self.tracer.trace_span(
            "extract_dataframe", {"query_length": len(query)}
        ):
            self.structured_logger.info("Starting single DataFrame extraction")

            try:
                @self.retry_policy
                @self.circuit_breaker
                def _extract():
                    job_config = (
                        bigquery.QueryJobConfig(
                            query_parameters=query_parameters or []
                        )
                        if bigquery.QueryJobConfig is not None
                        else None
                    )
                    query_job = (
                        self.client.query(query, job_config=job_config)
                        if job_config is not None
                        else self.client.query(query)
                    )
                    return query_job.to_dataframe()

                df = _extract()

                self.extraction_count += len(df)
                self.structured_logger.info(
                    "DataFrame extraction complete",
                    rows=len(df),
                    columns=len(df.columns),
                )
                self.metrics.record_extraction(len(df), 0)

                self.checkpoint_mgr.save_checkpoint(
                    "extraction_dataframe",
                    {"rows_extracted": len(df), "columns": len(df.columns)},
                    metadata={"timestamp": pd.Timestamp.now().isoformat()},
                )

                return df

            except Exception as e:
                self.failed_extractions += 1
                self.structured_logger.error(
                    f"DataFrame extraction failed: {e}",
                    error_type=type(e).__name__,
                    query_length=len(query),
                )
                self.metrics.increment_custom_metric("extraction_failures")
                self.dlq.enqueue(
                    {
                        "operation": "extract_dataframe",
                        "query_snippet": query[:200],
                    },
                    str(e),
                    source="extract_dataframe",
                    retry_count=0,
                )
                raise

    def estimate_cost(
        self, query: str, query_parameters: Optional[List[Any]] = None
    ) -> Tuple[int, float]:
        """Estimate query bytes processed and USD cost using BigQuery dry-run."""
        if not self.client:
            if not self.connect():
                raise RuntimeError("Failed to establish BigQuery connection")

        with self.tracer.trace_span("estimate_cost", {"query_length": len(query)}):
            try:
                self.structured_logger.info("Estimating query cost")

                @self.retry_policy
                def _estimate():
                    if bigquery.QueryJobConfig is not None:
                        job_config = bigquery.QueryJobConfig(
                            dry_run=True,
                            use_query_cache=False,
                            query_parameters=query_parameters or [],
                        )
                        query_job = self.client.query(query, job_config=job_config)
                    else:
                        query_job = self.client.query(query)
                    return int(query_job.total_bytes_processed or 0)

                bytes_processed = _estimate()
                cost_usd = (bytes_processed / (1024**4)) * 5.0  # $5 per TB

                self.structured_logger.info(
                    "Query cost estimated",
                    bytes_processed=bytes_processed,
                    cost_usd=cost_usd,
                )

                self.metrics.set_custom_metric(
                    "estimated_bytes_processed", bytes_processed
                )
                self.metrics.set_custom_metric("estimated_cost_usd", cost_usd)

                return bytes_processed, cost_usd

            except Exception as e:
                self.structured_logger.error(
                    f"Cost estimation failed: {e}",
                    error_type=type(e).__name__,
                )
                self.metrics.increment_custom_metric("cost_estimation_failures")
                self.dlq.enqueue(
                    {"operation": "estimate_cost"},
                    str(e),
                    source="estimate_cost",
                    retry_count=0,
                )
                raise
