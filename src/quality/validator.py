"""Data validation engine."""

import logging
import re
from typing import Dict, Any, List, Optional
import pandas as pd


logger = logging.getLogger(__name__)


class DataValidator:
    """Validates data for quality issues."""

    def __init__(self):
        """Initialize data validator."""
        self.validation_results = []

    def validate_nulls(
        self, df: pd.DataFrame, nullable_columns: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """Check for null values."""
        result = {
            "check": "null_values",
            "passed": True,
            "issues": [],
        }

        if len(df) == 0:
            return result

        nullable_set = set(nullable_columns or [])

        for column in df.columns:
            null_count = int(df[column].isnull().sum())
            null_pct = (null_count / len(df)) * 100

            if null_count > 0:
                if column not in nullable_set:
                    result["passed"] = False
                    result["issues"].append({
                        "column": column,
                        "type": "unexpected_nulls",
                        "count": null_count,
                        "percentage": null_pct,
                    })
                elif null_pct > 50:
                    result["issues"].append({
                        "column": column,
                        "type": "high_null_percentage",
                        "count": null_count,
                        "percentage": null_pct,
                        "severity": "warning",
                    })

        return result

    def validate_duplicates(
        self, df: pd.DataFrame, key_columns: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """Check for duplicate rows."""
        result = {
            "check": "duplicates",
            "passed": True,
            "issues": [],
        }

        if len(df) == 0:
            return result

        subset = key_columns if key_columns else None
        if subset:
            missing_cols = [c for c in subset if c not in df.columns]
            if missing_cols:
                result["passed"] = False
                result["issues"].append({
                    "type": "missing_key_columns",
                    "columns": missing_cols,
                })
                return result

        try:
            duplicate_mask = df.duplicated(subset=subset, keep=False)
            duplicate_count = int(duplicate_mask.sum())
        except TypeError:
            # Fallback if unhashable columns (e.g., list/dict) exist during full-row check
            duplicate_count = int(df.astype(str).duplicated(subset=subset, keep=False).sum())

        if duplicate_count > 0:
            result["passed"] = False
            result["issues"].append({
                "type": "duplicate_rows",
                "count": duplicate_count,
                "key_columns": subset or list(df.columns),
            })

        return result

    def validate_types(
        self, df: pd.DataFrame, expected_types: Optional[Dict[str, str]] = None
    ) -> Dict[str, Any]:
        """Check data types."""
        result = {
            "check": "data_types",
            "passed": True,
            "issues": [],
        }

        for column, expected_type in (expected_types or {}).items():
            if column not in df.columns:
                result["passed"] = False
                result["issues"].append({
                    "column": column,
                    "type": "missing_column",
                    "expected_type": expected_type,
                })
                continue

            actual_type = str(df[column].dtype)

            if (
                expected_type == "numeric"
                and not pd.api.types.is_numeric_dtype(df[column])
            ):
                result["passed"] = False
                result["issues"].append({
                    "column": column,
                    "type": "type_mismatch",
                    "expected": expected_type,
                    "actual": actual_type,
                })
            elif expected_type == "string" and not (
                pd.api.types.is_string_dtype(df[column])
                or df[column].dtype == "object"
            ):
                result["passed"] = False
                result["issues"].append({
                    "column": column,
                    "type": "type_mismatch",
                    "expected": expected_type,
                    "actual": actual_type,
                })
            elif expected_type == "datetime" and not (
                pd.api.types.is_datetime64_any_dtype(df[column])
            ):
                result["passed"] = False
                result["issues"].append({
                    "column": column,
                    "type": "type_mismatch",
                    "expected": expected_type,
                    "actual": actual_type,
                })

        return result

    def validate_ranges(
        self, df: pd.DataFrame, ranges: Optional[Dict[str, tuple]] = None
    ) -> Dict[str, Any]:
        """Check numeric ranges."""
        result = {
            "check": "ranges",
            "passed": True,
            "issues": [],
        }

        if len(df) == 0:
            return result

        for column, (min_val, max_val) in (ranges or {}).items():
            if column not in df.columns:
                continue

            numeric_series = pd.to_numeric(df[column], errors="coerce")
            invalid_non_numeric = int(
                (df[column].notna() & numeric_series.isna()).sum()
            )
            out_of_range = df[
                (numeric_series < min_val) | (numeric_series > max_val)
            ]
            bad_count = len(out_of_range) + invalid_non_numeric

            if bad_count > 0:
                result["passed"] = False
                result["issues"].append({
                    "column": column,
                    "type": "out_of_range",
                    "count": bad_count,
                    "percentage": (bad_count / len(df)) * 100,
                    "min": min_val,
                    "max": max_val,
                })

        return result

    def validate_string_patterns(
        self, df: pd.DataFrame, patterns: Optional[Dict[str, str]] = None
    ) -> Dict[str, Any]:
        """Check string patterns."""
        result = {
            "check": "string_patterns",
            "passed": True,
            "issues": [],
        }

        if len(df) == 0:
            return result

        for column, pattern in (patterns or {}).items():
            if column not in df.columns:
                continue

            compiled = re.compile(pattern)
            non_null = df[column].dropna().astype(str)
            non_matching = int((~non_null.str.match(compiled)).sum())

            if non_matching > 0:
                result["passed"] = False
                result["issues"].append({
                    "column": column,
                    "type": "pattern_mismatch",
                    "count": non_matching,
                    "percentage": (non_matching / len(df)) * 100,
                    "pattern": pattern,
                })

        return result

    def validate_all(
        self,
        df: pd.DataFrame,
        nullable_columns: Optional[List[str]] = None,
        key_columns: Optional[List[str]] = None,
        expected_types: Optional[Dict[str, str]] = None,
        ranges: Optional[Dict[str, tuple]] = None,
        patterns: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Run all validation checks."""
        logger.info(
            f"Starting validation of {len(df)} rows, {len(df.columns)} columns"
        )

        results = {
            "timestamp": pd.Timestamp.now().isoformat(),
            "row_count": len(df),
            "column_count": len(df.columns),
            "checks": [],
            "passed": True,
        }

        checks = [
            self.validate_nulls(df, nullable_columns),
            self.validate_duplicates(df, key_columns or []),
            self.validate_types(df, expected_types or {}),
            self.validate_ranges(df, ranges or {}),
            self.validate_string_patterns(df, patterns or {}),
        ]

        for check in checks:
            results["checks"].append(check)
            if not check["passed"]:
                results["passed"] = False

        logger.info(
            f"Validation complete: "
            f"{'PASSED' if results['passed'] else 'FAILED'}"
        )
        return results
