# src/transform.py
"""
Data transformation pipeline with quality validation and resilience.
"""

import pandas as pd
from typing import Callable, List, Dict, Any, Optional

from .app_config import config
from .utils import timer
from .resilience import RetryPolicy, CircuitBreaker, DeadLetterQueue
from .monitoring import StructuredLogger, get_metrics_collector, get_tracer
from .pipeline import CheckpointManager
from .quality import DataValidator, RuleSet, QualityChecker
from .performance import MemoryOptimizer


class DataTransformer:
    """Transform data with quality checks and job-isolated resilience."""

    def __init__(
        self,
        retry_policy: Optional[RetryPolicy] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
        dlq: Optional[DeadLetterQueue] = None,
        checkpoint_mgr: Optional[CheckpointManager] = None,
        metrics=None,
        tracer=None,
        structured_logger: Optional[StructuredLogger] = None,
        memory_optimizer: Optional[MemoryOptimizer] = None,
    ):
        self.retry_policy = retry_policy or RetryPolicy(
            max_retries=3, initial_delay=2
        )
        self.circuit_breaker = circuit_breaker or CircuitBreaker(
            failure_threshold=5, recovery_timeout=60
        )
        self.dlq = dlq or DeadLetterQueue(dlq_dir="dlq")
        self.checkpoint_mgr = checkpoint_mgr or CheckpointManager()
        self.metrics = metrics or get_metrics_collector(namespace="bq2pg")
        self.tracer = tracer or get_tracer(service_name="bq2pg_transformer")
        self.structured_logger = structured_logger or StructuredLogger(
            "transform", level="INFO"
        )
        self.memory_optimizer = memory_optimizer or MemoryOptimizer()

        self.validator = DataValidator()
        self.quality_checker = QualityChecker()
        self.transformed_count = 0
        self.failed_transforms = 0
        self.transformations: Dict[str, Callable] = {}

    def register_transformation(self, name: str, func: Callable):
        """Register a transformation function."""
        self.transformations[name] = func
        self.structured_logger.info(f"Registered transformation: {name}")

    @timer
    def clean_data(
        self,
        df: pd.DataFrame,
        deduplicate: bool = True,
        fill_strategy: str = "none",
    ) -> pd.DataFrame:
        """
        Clean data: optional deduplication, explicit null handling, and type normalization.

        By default, fill_strategy='none' preserves NULLs so warehouse fidelity is
        not silently distorted by chunk-local median imputation.
        """
        with self.tracer.trace_span(
            "clean_data", {"rows": len(df), "columns": len(df.columns)}
        ):
            try:
                self.structured_logger.info("Starting data cleaning")
                original_rows = len(df)

                if deduplicate:
                    try:
                        df_clean = df.drop_duplicates()
                    except TypeError:
                        # Unhashable array/dict columns
                        hashable_cols = [
                            c
                            for c in df.columns
                            if not df[c].apply(lambda x: isinstance(x, (list, dict))).any()
                        ]
                        df_clean = (
                            df.drop_duplicates(subset=hashable_cols)
                            if hashable_cols
                            else df.copy()
                        )
                else:
                    df_clean = df.copy()

                duplicates_removed = original_rows - len(df_clean)
                if duplicates_removed > 0:
                    self.structured_logger.info(
                        "Removed duplicate rows",
                        duplicates_removed=duplicates_removed,
                    )

                if fill_strategy == "median_empty":
                    for col in df_clean.columns:
                        if df_clean[col].isna().any():
                            null_count = int(df_clean[col].isna().sum())
                            if pd.api.types.is_numeric_dtype(df_clean[col]):
                                median_val = df_clean[col].median()
                                if pd.notna(median_val):
                                    df_clean[col] = df_clean[col].fillna(median_val)
                                strategy_used = "median"
                            elif (
                                pd.api.types.is_string_dtype(df_clean[col])
                                or df_clean[col].dtype == "object"
                            ):
                                df_clean[col] = df_clean[col].fillna("")
                                strategy_used = "empty"
                            else:
                                continue

                            self.structured_logger.info(
                                f"Filled nulls in {col}",
                                null_count=null_count,
                                strategy=strategy_used,
                            )

                for col, dtype in config.TYPE_MAPPINGS.items():
                    if col in df_clean.columns:
                        try:
                            if str(dtype).startswith("datetime"):
                                df_clean[col] = pd.to_datetime(
                                    df_clean[col], errors="coerce"
                                )
                            else:
                                df_clean[col] = df_clean[col].astype(dtype)
                        except Exception as e:
                            self.structured_logger.warning(
                                f"Type conversion failed for {col}",
                                column=col,
                                target_type=dtype,
                                error=str(e),
                            )

                self.structured_logger.info(
                    "Data cleaning complete",
                    rows_remaining=len(df_clean),
                    rows_removed=original_rows - len(df_clean),
                )
                self.metrics.set_custom_metric(
                    "cleaning_rows_removed", duplicates_removed
                )

                return df_clean

            except Exception as e:
                self.failed_transforms += 1
                self.structured_logger.error(
                    f"Data cleaning failed: {e}",
                    error_type=type(e).__name__,
                    rows=len(df),
                )
                self.metrics.increment_custom_metric("cleaning_failures")
                self.dlq.enqueue(
                    {"operation": "clean_data", "rows": len(df)},
                    str(e),
                    source="transform_clean",
                    retry_count=0,
                )
                raise

    @timer
    def validate_data(
        self,
        df: pd.DataFrame,
        rules: Optional[RuleSet] = None,
        nullable_columns: Optional[List[str]] = None,
        key_columns: Optional[List[str]] = None,
        expected_types: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Validate data quality using DataValidator and optional RuleSet."""
        with self.tracer.trace_span("validate_data", {"rows": len(df)}):
            try:
                self.structured_logger.info("Starting data validation")

                validation_results: Dict[str, Any] = {
                    "null_checks": self.validator.validate_nulls(
                        df, nullable_columns=nullable_columns
                    ),
                    "duplicate_checks": self.validator.validate_duplicates(
                        df, key_columns=key_columns
                    ),
                    "type_checks": self.validator.validate_types(
                        df, expected_types=expected_types
                    ),
                }

                failed_rows = 0
                if rules:
                    rule_report = rules.validate_dataframe(df)
                    validation_results["rule_checks"] = rule_report
                    failed_rows = max(failed_rows, rule_report["invalid_rows"])

                for check_name, check_res in validation_results.items():
                    if check_name == "rule_checks":
                        continue
                    if isinstance(check_res, dict) and not check_res.get("passed", True):
                        for issue in check_res.get("issues", []):
                            failed_rows = max(
                                failed_rows, int(issue.get("count", 0))
                            )

                total_rows = len(df)
                failed_rows = min(failed_rows, total_rows)
                valid_rows = total_rows - failed_rows
                quality_score = (
                    (valid_rows / total_rows) * 100 if total_rows > 0 else 100.0
                )

                self.quality_checker.record_check(
                    check_name="full_validation",
                    passed=(failed_rows == 0),
                    records_total=total_rows,
                    records_valid=valid_rows,
                    records_invalid=failed_rows,
                    metadata={"columns": len(df.columns)},
                )

                self.structured_logger.info(
                    "Validation complete",
                    quality_score=quality_score,
                    valid_rows=valid_rows,
                    total_rows=total_rows,
                )
                self.metrics.set_custom_metric(
                    "validation_quality_score", quality_score
                )

                return {
                    "validation_results": validation_results,
                    "quality_score": quality_score,
                    "valid_rows": valid_rows,
                    "total_rows": total_rows,
                }

            except Exception as e:
                self.failed_transforms += 1
                self.structured_logger.error(
                    f"Validation failed: {e}",
                    error_type=type(e).__name__,
                )
                self.metrics.increment_custom_metric("validation_failures")
                self.dlq.enqueue(
                    {"operation": "validate_data"},
                    str(e),
                    source="transform_validate",
                    retry_count=0,
                )
                raise

    @timer
    def transform(
        self,
        df: pd.DataFrame,
        transformations: Optional[List[str]] = None,
        job_id: Optional[str] = None,
    ) -> pd.DataFrame:
        """Apply registered transformations."""
        with self.tracer.trace_span(
            "transform",
            {"rows": len(df), "transformations": len(transformations or [])},
        ):
            try:
                df_transformed = df.copy()
                transformations = transformations or list(
                    self.transformations.keys()
                )

                for transform_name in transformations:
                    if transform_name not in self.transformations:
                        self.structured_logger.warning(
                            f"Transformation not found: {transform_name}",
                            available=list(self.transformations.keys()),
                        )
                        continue

                    with self.tracer.trace_span(
                        f"apply_transformation_{transform_name}",
                        {"rows": len(df_transformed)},
                    ):
                        try:
                            transform_func = self.transformations[transform_name]
                            df_transformed = transform_func(df_transformed)

                            self.structured_logger.info(
                                f"Applied transformation: {transform_name}",
                                rows_after=len(df_transformed),
                            )
                            self.metrics.increment_custom_metric(
                                f"transformations_applied_{transform_name}"
                            )
                        except Exception as e:
                            self.structured_logger.error(
                                f"Transformation {transform_name} failed: {e}",
                                error_type=type(e).__name__,
                            )
                            self.metrics.increment_custom_metric(
                                f"transformation_failures_{transform_name}"
                            )
                            raise

                self.transformed_count += len(df_transformed)
                self.structured_logger.info(
                    "All transformations complete",
                    rows_transformed=len(df_transformed),
                    total_transformed=self.transformed_count,
                )

                pipeline_key = f"transformation_{job_id}" if job_id else "transformation"
                self.checkpoint_mgr.save_checkpoint(
                    pipeline_key,
                    {
                        "rows_transformed": len(df_transformed),
                        "transformations": transformations,
                    },
                    metadata={"timestamp": pd.Timestamp.now().isoformat()},
                )

                return df_transformed

            except Exception as e:
                self.failed_transforms += 1
                self.structured_logger.error(
                    f"Transform failed: {e}",
                    error_type=type(e).__name__,
                    rows=len(df),
                )
                self.metrics.increment_custom_metric("transform_failures")
                self.dlq.enqueue(
                    {
                        "operation": "transform",
                        "transformations": transformations,
                    },
                    str(e),
                    source="transform",
                    retry_count=0,
                )
                raise

    @timer
    def process_pipeline(
        self,
        df: pd.DataFrame,
        clean: bool = True,
        validate: bool = True,
        transformations: Optional[List[str]] = None,
        rules: Optional[RuleSet] = None,
        deduplicate: bool = True,
        fill_strategy: str = "none",
        nullable_columns: Optional[List[str]] = None,
        key_columns: Optional[List[str]] = None,
        expected_types: Optional[Dict[str, str]] = None,
        job_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Run complete transformation pipeline."""
        with self.tracer.trace_span("process_pipeline", {"rows": len(df)}):
            try:
                self.structured_logger.info("Starting transformation pipeline")

                result: Dict[str, Any] = {
                    "original_rows": len(df),
                    "steps": [],
                }

                df_processed = df.copy()

                if not self.memory_optimizer.check_memory_usage():
                    self.structured_logger.warning(
                        "Memory usage high, optimizing..."
                    )
                    self.memory_optimizer.cleanup()

                if clean:
                    with self.tracer.trace_span("pipeline_clean"):
                        df_processed = self.clean_data(
                            df_processed,
                            deduplicate=deduplicate,
                            fill_strategy=fill_strategy,
                        )
                        result["steps"].append("clean")
                        result["rows_after_clean"] = len(df_processed)

                if validate:
                    with self.tracer.trace_span("pipeline_validate"):
                        validation_report = self.validate_data(
                            df_processed,
                            rules=rules,
                            nullable_columns=nullable_columns,
                            key_columns=key_columns,
                            expected_types=expected_types,
                        )
                        result["validation"] = validation_report
                        result["steps"].append("validate")

                if transformations or self.transformations:
                    with self.tracer.trace_span("pipeline_transform"):
                        df_processed = self.transform(
                            df_processed, transformations, job_id=job_id
                        )
                        result["steps"].append("transform")
                        result["rows_after_transform"] = len(df_processed)

                result["final_rows"] = len(df_processed)
                result["data"] = df_processed

                self.structured_logger.info(
                    "Transformation pipeline complete",
                    original_rows=result["original_rows"],
                    final_rows=result["final_rows"],
                    steps=result["steps"],
                )
                self.metrics.set_custom_metric(
                    "pipeline_rows_processed", result["final_rows"]
                )

                return result

            except Exception as e:
                self.structured_logger.error(
                    f"Pipeline failed: {e}",
                    error_type=type(e).__name__,
                )
                self.metrics.increment_custom_metric("pipeline_failures")
                self.dlq.enqueue(
                    {"operation": "process_pipeline"},
                    str(e),
                    source="transform_pipeline",
                    retry_count=0,
                )
                raise

    def get_quality_report(self) -> Dict[str, Any]:
        """Get quality metrics report."""
        return self.quality_checker.get_quality_report()


def normalize_text(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize text columns (lowercase, strip whitespace)."""
    result = df.copy()
    text_cols = [
        c
        for c in result.columns
        if pd.api.types.is_string_dtype(result[c]) or result[c].dtype == "object"
    ]
    for col in text_cols:
        if result[col].dropna().apply(lambda x: isinstance(x, str)).all():
            result[col] = result[col].str.lower().str.strip()
    return result


def standardize_dates(df: pd.DataFrame) -> pd.DataFrame:
    """Standardize date columns."""
    result = df.copy()
    date_cols = [
        col
        for col in result.columns
        if "date" in col.lower() or "time" in col.lower()
    ]
    for col in date_cols:
        result[col] = pd.to_datetime(result[col], errors="coerce")
    return result


def deduplicate_rows(df: pd.DataFrame) -> pd.DataFrame:
    """Remove duplicate rows based on non-audit columns."""
    key_cols = [
        col for col in df.columns if col not in ["created_at", "updated_at"]
    ]
    return df.drop_duplicates(subset=key_cols, keep="first")


def handle_missing_values(
    df: pd.DataFrame, strategy: str = "none"
) -> pd.DataFrame:
    """Handle missing values explicitly according to strategy."""
    if strategy == "drop":
        return df.dropna()
    if strategy == "ffill":
        return df.ffill()
    if strategy == "bfill":
        return df.bfill()
    if strategy == "ffill_bfill":
        return df.ffill().bfill()
    return df.copy()
