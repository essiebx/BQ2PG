# src/load.py
"""
Load data into PostgreSQL with safe array/JSON serialization, batch execution,
idempotent conflict handling, and job-isolated resilience.
"""

import json
from typing import Any, Iterable, List, Optional
import numpy as np
import pandas as pd

try:
    from sqlalchemy import create_engine, text
except ImportError:  # pragma: no cover - optional in minimal test envs
    create_engine = None
    text = lambda s: s  # noqa: E731

try:
    from psycopg2.extras import execute_values
except ImportError:  # pragma: no cover
    execute_values = None

from .app_config import config
from .utils import logger, timer
from .schema_mapper import (
    generate_create_table_from_bq_schema,
    generate_create_table_sql,
    validate_pg_identifier,
)
from .resilience import RetryPolicy, CircuitBreaker, DeadLetterQueue
from .monitoring import StructuredLogger, get_metrics_collector, get_tracer
from .performance import MemoryOptimizer
from .pipeline import CheckpointManager


def format_pg_array_literal(values: Any) -> str:
    """Format a Python sequence as a valid PostgreSQL array literal."""
    if values is None:
        return "{}"
    if isinstance(values, np.ndarray):
        values = values.tolist()
    if not isinstance(values, (list, tuple)):
        return str(values)
    escaped = []
    for item in values:
        if item is None:
            escaped.append("NULL")
        else:
            s = str(item).replace("\\", "\\\\").replace('"', '\\"')
            escaped.append(f'"{s}"')
    return "{" + ",".join(escaped) + "}"


def _normalize_cell_value(val: Any) -> Any:
    """Normalize pandas/numpy scalars, arrays, and structs for psycopg2."""
    if val is None:
        return None
    if isinstance(val, np.ndarray):
        val = val.tolist()
    if isinstance(val, dict):
        return json.dumps(val, default=str)
    if isinstance(val, list):
        if any(isinstance(item, dict) for item in val):
            return json.dumps(val, default=str)
        return val
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(val, pd.Timestamp):
        return val.to_pydatetime()
    if isinstance(val, np.generic):
        return val.item()
    return val


class PostgresLoader:
    """Load data into PostgreSQL with job-isolated resilience patterns."""

    def __init__(
        self,
        connection_string: Optional[str] = None,
        retry_policy: Optional[RetryPolicy] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
        dlq: Optional[DeadLetterQueue] = None,
        checkpoint_mgr: Optional[CheckpointManager] = None,
        metrics=None,
        tracer=None,
        structured_logger: Optional[StructuredLogger] = None,
        memory_optimizer: Optional[MemoryOptimizer] = None,
    ):
        self.engine = None
        self.connection_string = connection_string
        self.load_count = 0
        self.failed_rows = 0

        self.retry_policy = retry_policy or RetryPolicy(
            max_retries=3, initial_delay=2
        )
        self.circuit_breaker = circuit_breaker or CircuitBreaker(
            failure_threshold=5, recovery_timeout=60
        )
        self.dlq = dlq or DeadLetterQueue(dlq_dir="dlq")
        self.checkpoint_mgr = checkpoint_mgr or CheckpointManager()
        self.metrics = metrics or get_metrics_collector(namespace="bq2pg")
        self.tracer = tracer or get_tracer(service_name="bq2pg_loader")
        self.structured_logger = structured_logger or StructuredLogger(
            "load", level="INFO"
        )
        self.memory_optimizer = memory_optimizer or MemoryOptimizer()

        if connection_string is not None:
            self.connect(connection_string)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self) -> None:
        """Dispose SQLAlchemy engine and release pooled DB connections."""
        if self.engine is not None:
            try:
                self.engine.dispose()
            except Exception as e:
                logger.warning(f"Error disposing database engine: {e}")
            finally:
                self.engine = None

    def connect(self, connection_string: Optional[Any] = None) -> bool:
        """Connect to PostgreSQL with circuit breaker and retry."""
        if create_engine is None:
            raise ImportError(
                "sqlalchemy is required to connect to PostgreSQL"
            )

        conn_str = (
            connection_string
            if connection_string is not None
            else self.connection_string
            or getattr(config, "postgres_connection_string", None)
        )

        @self.circuit_breaker
        def _connect():
            try:
                if not conn_str:
                    raise ValueError("No PostgreSQL connection string provided")
                self.engine = create_engine(conn_str, pool_pre_ping=True)
                with self.engine.connect() as conn:
                    conn.execute(text("SELECT 1"))
                self.structured_logger.info(
                    "Connected to PostgreSQL",
                    component="load",
                )
                self.metrics.set_custom_metric("postgres_connection_status", 1)
                return True
            except Exception as e:
                self.structured_logger.error(
                    f"PostgreSQL connection failed: {type(e).__name__}",
                    error_type=type(e).__name__,
                    component="load",
                )
                self.metrics.set_custom_metric("postgres_connection_status", 0)
                raise

        try:
            return self.retry_policy.retry(_connect)
        except Exception as e:
            logger.error(
                f"[ERROR] PostgreSQL connection failed after retries: {type(e).__name__}"
            )
            return False

    def drop_table(self, table_name: str) -> bool:
        """Drop table if exists."""
        try:
            safe_table = validate_pg_identifier(table_name)
        except ValueError as e:
            self.structured_logger.error(str(e))
            return False

        try:
            with self.engine.begin() as conn:
                conn.execute(text(f'DROP TABLE IF EXISTS "{safe_table}"'))
            self.structured_logger.info(f"Dropped table if existed: {safe_table}")
            return True
        except Exception as e:
            self.structured_logger.error(f"Failed to drop table: {e}")
            return False

    def create_table(
        self,
        table_name: str = "patents",
        bq_schema: Optional[Iterable[Any]] = None,
        primary_key: Optional[str] = None,
        drop_if_exists: bool = False,
    ) -> bool:
        """Create target table safely (dynamic BigQuery schema or default patents DDL)."""

        @self.retry_policy
        def _create():
            try:
                if bq_schema is not None:
                    sql = generate_create_table_from_bq_schema(
                        table_name=table_name,
                        bq_schema=bq_schema,
                        primary_key=primary_key,
                        drop_if_exists=drop_if_exists,
                    )
                else:
                    sql = generate_create_table_sql(
                        table_name=table_name,
                        drop_if_exists=drop_if_exists,
                    )

                with self.engine.begin() as conn:
                    for stmt in [s.strip() for s in sql.split(";") if s.strip()]:
                        conn.execute(text(stmt))
                self.structured_logger.info(f"Ensured table exists: {table_name}")
                return True
            except Exception as e:
                self.structured_logger.error(f"Failed to create table: {e}")
                self.dlq.enqueue(
                    {"table": table_name},
                    str(e),
                    source="load_create_table",
                    retry_count=0,
                )
                raise

        try:
            return _create()
        except Exception as e:
            logger.error(f"[ERROR] Failed to create table: {e}")
            return False

    def _prepare_dataframe_for_sql(self, df: pd.DataFrame) -> pd.DataFrame:
        """Prepare DataFrame for fallback SQLAlchemy to_sql insertion."""
        prepared = df.copy()
        for col in prepared.columns:
            prepared[col] = prepared[col].apply(
                lambda x: format_pg_array_literal(x)
                if isinstance(x, (list, np.ndarray))
                else _normalize_cell_value(x)
            )
        return prepared

    def _execute_values_insert(
        self,
        df: pd.DataFrame,
        safe_table: str,
        conflict_key: Optional[str] = None,
        page_size: int = 2000,
    ) -> bool:
        """Fast batch insert using psycopg2.extras.execute_values."""
        if execute_values is None or not hasattr(self.engine, "raw_connection"):
            return False

        raw_conn = self.engine.raw_connection()
        if not hasattr(raw_conn, "cursor"):
            return False

        cols: List[str] = [validate_pg_identifier(c) for c in df.columns]
        quoted_cols = ", ".join(f'"{c}"' for c in cols)

        conflict_clause = ""
        if conflict_key:
            safe_pk = validate_pg_identifier(conflict_key)
            if safe_pk in cols:
                conflict_clause = f' ON CONFLICT ("{safe_pk}") DO NOTHING'

        insert_sql = (
            f'INSERT INTO "{safe_table}" ({quoted_cols}) VALUES %s{conflict_clause}'
        )

        rows = [
            tuple(_normalize_cell_value(val) for val in row)
            for row in df.itertuples(index=False, name=None)
        ]

        try:
            with raw_conn.cursor() as cursor:
                execute_values(
                    cursor, insert_sql, rows, page_size=page_size
                )
            raw_conn.commit()
            return True
        except Exception:
            raw_conn.rollback()
            raise
        finally:
            raw_conn.close()

    @timer
    def load_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        if_exists: str = "append",
        conflict_key: Optional[str] = None,
        job_id: Optional[str] = None,
    ) -> bool:
        """Load DataFrame to PostgreSQL with batch optimization and resilience."""
        safe_table = validate_pg_identifier(table_name)
        if len(df) == 0:
            return True

        with self.tracer.trace_span(
            "load_dataframe", {"table": safe_table, "rows": len(df)}
        ):
            try:
                if not self.memory_optimizer.check_memory_usage():
                    self.structured_logger.warning(
                        "Memory usage high, optimizing...",
                        memory_pct=self.memory_optimizer.get_memory_stats().percent,
                    )
                    self.memory_optimizer.cleanup()

                @self.retry_policy
                @self.circuit_breaker
                def _load():
                    used_fast_path = False
                    if if_exists == "append" and execute_values is not None:
                        try:
                            used_fast_path = self._execute_values_insert(
                                df, safe_table, conflict_key=conflict_key
                            )
                        except TypeError:
                            # e.g., MagicMock raw_connection in unit tests
                            used_fast_path = False

                    if not used_fast_path:
                        prepared = self._prepare_dataframe_for_sql(df)
                        prepared.to_sql(
                            safe_table,
                            self.engine,
                            if_exists=if_exists,
                            index=False,
                            chunksize=1000,
                        )

                _load()

                self.load_count += len(df)
                self.structured_logger.info(
                    f"Loaded {len(df):,} rows",
                    table=safe_table,
                    total_loaded=self.load_count,
                )
                self.metrics.record_load(len(df), 0)

                checkpoint_key = f"loading_{job_id}" if job_id else "loading"
                self.checkpoint_mgr.save_checkpoint(
                    checkpoint_key,
                    {"rows_loaded": self.load_count, "table": safe_table},
                    metadata={
                        "timestamp": pd.Timestamp.now().isoformat(),
                        "job_id": job_id,
                    },
                )

                return True

            except Exception as e:
                self.failed_rows += len(df)
                self.structured_logger.error(
                    f"Load failed: {e}",
                    error_type=type(e).__name__,
                    table=safe_table,
                    rows_failed=len(df),
                )
                self.metrics.record_load(len(df), 0, failed=len(df))
                self.metrics.increment_custom_metric("load_failures")

                self.dlq.enqueue(
                    {"rows": len(df), "table": safe_table, "job_id": job_id},
                    str(e),
                    source="load",
                    retry_count=0,
                )

                return False

    def load_in_chunks(
        self,
        data_generator,
        table_name: str,
        conflict_key: Optional[str] = None,
        job_id: Optional[str] = None,
    ) -> int:
        """Load data from generator in chunks with monitoring and resilience."""
        safe_table = validate_pg_identifier(table_name)

        with self.tracer.trace_span("load_in_chunks", {"table": safe_table}):
            total_rows = 0
            failed_chunks = 0

            try:
                for chunk_num, df_chunk in data_generator:
                    with self.tracer.trace_span(
                        "load_chunk",
                        {"chunk": chunk_num, "rows": len(df_chunk)},
                    ):
                        self.structured_logger.info(
                            "Loading chunk",
                            chunk_num=chunk_num,
                            rows=len(df_chunk),
                            table=safe_table,
                        )

                        if not self.memory_optimizer.check_memory_usage():
                            self.structured_logger.warning(
                                "Memory high, optimizing...",
                                memory_pct=(
                                    self.memory_optimizer.get_memory_stats().percent
                                ),
                            )
                            self.memory_optimizer.cleanup()

                        success = self.load_dataframe(
                            df_chunk,
                            safe_table,
                            if_exists="append",
                            conflict_key=conflict_key,
                            job_id=job_id,
                        )
                        if not success:
                            self.structured_logger.error(
                                f"Chunk {chunk_num} load failed",
                                chunk_num=chunk_num,
                                rows=len(df_chunk),
                            )
                            failed_chunks += 1
                            self.metrics.increment_custom_metric("chunk_failures")
                        else:
                            total_rows += len(df_chunk)
                            self.metrics.set_custom_metric(
                                "chunks_processed", chunk_num + 1
                            )

                self.structured_logger.info(
                    "Chunk loading complete",
                    total_rows=total_rows,
                    failed_chunks=failed_chunks,
                    table=safe_table,
                )

                checkpoint_key = (
                    f"loading_chunks_{job_id}" if job_id else "loading_chunks"
                )
                self.checkpoint_mgr.save_checkpoint(
                    checkpoint_key,
                    {
                        "rows_loaded": total_rows,
                        "chunks_failed": failed_chunks,
                        "table": safe_table,
                    },
                    metadata={
                        "timestamp": pd.Timestamp.now().isoformat(),
                        "job_id": job_id,
                    },
                )

                return total_rows

            except Exception as e:
                self.structured_logger.error(
                    f"Chunk load failed: {e}",
                    error_type=type(e).__name__,
                    table=safe_table,
                )
                self.metrics.increment_custom_metric("chunked_load_failures")

                self.dlq.enqueue(
                    {
                        "table": safe_table,
                        "operation": "load_in_chunks",
                        "job_id": job_id,
                    },
                    str(e),
                    source="load",
                    retry_count=0,
                )

                raise
