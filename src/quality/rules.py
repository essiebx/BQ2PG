"""Validation rules and rule sets for data quality."""

import logging
import math
import re
from typing import Callable, Any, Dict, List, Optional
from dataclasses import dataclass
from enum import Enum
import pandas as pd

logger = logging.getLogger(__name__)


def _is_missing(value: Any) -> bool:
    """Safely check if scalar value is None/NaN/NaT."""
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        res = pd.isna(value)
        if isinstance(res, bool):
            return res
        if hasattr(res, "__bool__") and not hasattr(res, "__len__"):
            return bool(res)
        return False
    except Exception:
        return False


class RuleType(Enum):
    """Types of validation rules."""

    NOT_NULL = "not_null"
    UNIQUE = "unique"
    RANGE = "range"
    PATTERN = "pattern"
    CUSTOM = "custom"
    REFERENTIAL = "referential"


@dataclass
class ValidationRule:
    """Represents a single validation rule."""

    name: str
    rule_type: RuleType
    column: str
    condition: Any
    error_message: str
    severity: str = "error"  # "error", "warning"

    def validate(self, value: Any) -> tuple[bool, Optional[str]]:
        """Validate a value against the rule."""
        validators = {
            RuleType.NOT_NULL: self._validate_not_null,
            RuleType.RANGE: self._validate_range,
            RuleType.PATTERN: self._validate_pattern,
            RuleType.CUSTOM: self._validate_custom,
        }
        handler = validators.get(self.rule_type)
        if handler is None:
            return True, None
        return handler(value)

    def _validate_not_null(self, value: Any) -> tuple[bool, Optional[str]]:
        """Validate that a value is present and non-blank."""
        if _is_missing(value) or (isinstance(value, str) and value.strip() == ""):
            return False, f"{self.error_message} (value: {value})"
        return True, None

    def _validate_range(self, value: Any) -> tuple[bool, Optional[str]]:
        """Validate that a numeric value falls within [min_val, max_val]."""
        if _is_missing(value):
            return True, None
        min_val, max_val = self.condition
        try:
            if not (min_val <= value <= max_val):
                return False, (
                    f"{self.error_message} (value: {value}, range: {min_val}-{max_val})"
                )
        except TypeError as e:
            return False, f"{self.error_message} (invalid type: {e})"
        return True, None

    def _validate_pattern(self, value: Any) -> tuple[bool, Optional[str]]:
        """Validate that a string representation matches a regex pattern."""
        if _is_missing(value):
            return True, None
        if not re.match(self.condition, str(value)):
            return False, (
                f"{self.error_message} (value: {value}, pattern: {self.condition})"
            )
        return True, None

    def _validate_custom(self, value: Any) -> tuple[bool, Optional[str]]:
        """Validate a value using a custom callable predicate."""
        try:
            if callable(self.condition) and not self.condition(value):
                return False, self.error_message
            return True, None
        except Exception as e:
            return False, f"{self.error_message} (error: {str(e)})"


class RuleSet:
    """Collection of validation rules."""

    def __init__(self, name: str = "default"):
        self.name = name
        self.rules: Dict[str, List[ValidationRule]] = {}

    def add_rule(self, rule: ValidationRule) -> None:
        if rule.column not in self.rules:
            self.rules[rule.column] = []
        self.rules[rule.column].append(rule)
        logger.debug(f"Added rule '{rule.name}' for column '{rule.column}'")

    def add_not_null_rule(
        self, column: str, error_message: Optional[str] = None
    ) -> None:
        error_msg = error_message or f"Column '{column}' cannot be null"
        self.add_rule(
            ValidationRule(
                name=f"{column}_not_null",
                rule_type=RuleType.NOT_NULL,
                column=column,
                condition=None,
                error_message=error_msg,
            )
        )

    def add_range_rule(
        self,
        column: str,
        min_val: float,
        max_val: float,
        error_message: Optional[str] = None,
    ) -> None:
        error_msg = error_message or (
            f"Column '{column}' must be between {min_val} and {max_val}"
        )
        self.add_rule(
            ValidationRule(
                name=f"{column}_range_{min_val}_{max_val}",
                rule_type=RuleType.RANGE,
                column=column,
                condition=(min_val, max_val),
                error_message=error_msg,
            )
        )

    def add_pattern_rule(
        self, column: str, pattern: str, error_message: Optional[str] = None
    ) -> None:
        error_msg = error_message or (
            f"Column '{column}' does not match pattern '{pattern}'"
        )
        self.add_rule(
            ValidationRule(
                name=f"{column}_pattern_{pattern[:20]}",
                rule_type=RuleType.PATTERN,
                column=column,
                condition=pattern,
                error_message=error_msg,
            )
        )

    def add_custom_rule(
        self, column: str, validator_func: Callable, error_message: str
    ) -> None:
        self.add_rule(
            ValidationRule(
                name=f"{column}_custom_{validator_func.__name__}",
                rule_type=RuleType.CUSTOM,
                column=column,
                condition=validator_func,
                error_message=error_message,
            )
        )

    def get_rules_for_column(self, column: str) -> List[ValidationRule]:
        return self.rules.get(column, [])

    def get_all_rules(self) -> List[ValidationRule]:
        all_rules = []
        for rules in self.rules.values():
            all_rules.extend(rules)
        return all_rules

    def validate_row(self, row: Dict[str, Any]) -> tuple[bool, List[str]]:
        """Validate a single row against all rules."""
        errors = []

        for column, rules in self.rules.items():
            if column not in row:
                errors.append(f"Column '{column}' not found in row")
                continue

            value = row[column]
            for rule in rules:
                is_valid, error_msg = rule.validate(value)
                if not is_valid and error_msg:
                    errors.append(error_msg)

        return len(errors) == 0, errors

    @staticmethod
    def _compute_vectorized_mask(series: pd.Series, rule: ValidationRule) -> Optional[pd.Series]:
        """Compute a boolean failure mask for vectorized rule types, or None for custom rules."""
        if rule.rule_type == RuleType.NOT_NULL:
            mask = series.isna()
            if series.dtype == "object" or pd.api.types.is_string_dtype(series):
                mask = mask | (series.fillna("").astype(str).str.strip() == "")
            return mask

        if rule.rule_type == RuleType.UNIQUE:
            return series.duplicated(keep=False)

        if rule.rule_type == RuleType.RANGE:
            min_val, max_val = rule.condition
            num_series = pd.to_numeric(series, errors="coerce")
            return series.notna() & (
                num_series.isna() | (num_series < min_val) | (num_series > max_val)
            )

        if rule.rule_type == RuleType.PATTERN:
            compiled = re.compile(rule.condition)
            non_null_str = series.dropna().astype(str)
            bad_idx = non_null_str.index[~non_null_str.str.match(compiled)]
            mask = pd.Series(False, index=series.index)
            if len(bad_idx) > 0:
                mask.loc[bad_idx] = True
            return mask

        return None

    def validate_dataframe(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Validate a DataFrame using vectorized pandas masks where possible."""
        total = len(df)
        if total == 0:
            return {"valid_rows": 0, "invalid_rows": 0, "errors": []}

        invalid_mask = pd.Series(False, index=df.index)
        row_errors: Dict[Any, List[str]] = {}

        def _record_failures(mask: pd.Series, message: str) -> None:
            nonlocal invalid_mask
            if mask.any():
                invalid_mask = invalid_mask | mask
                for idx in df.index[mask]:
                    row_errors.setdefault(idx, []).append(message)

        for column, rules in self.rules.items():
            if column not in df.columns:
                _record_failures(
                    pd.Series(True, index=df.index),
                    f"Column '{column}' not found in DataFrame",
                )
                continue

            series = df[column]
            for rule in rules:
                mask = self._compute_vectorized_mask(series, rule)
                if mask is not None:
                    _record_failures(mask, rule.error_message)
                elif rule.rule_type == RuleType.CUSTOM:
                    for idx, val in series.items():
                        is_valid, err_msg = rule.validate(val)
                        if not is_valid:
                            invalid_mask.loc[idx] = True
                            row_errors.setdefault(idx, []).append(
                                err_msg or rule.error_message
                            )

        invalid_count = int(invalid_mask.sum())
        errors_list = [
            {"row": idx, "errors": errs} for idx, errs in row_errors.items()
        ]
        return {
            "valid_rows": total - invalid_count,
            "invalid_rows": invalid_count,
            "errors": errors_list,
        }
