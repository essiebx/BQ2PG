"""Unit tests for DataTransformer, DataValidator, and RuleSet."""

import pandas as pd

from src.pipeline import CheckpointManager
from src.quality.rules import RuleSet
from src.quality.validator import DataValidator
from src.resilience import DeadLetterQueue
from src.transform import DataTransformer


class TestDataValidator:
    def test_validate_empty_dataframe_no_zero_division(self):
        validator = DataValidator()
        df = pd.DataFrame({"id": [], "code": []})
        res = validator.validate_all(
            df,
            key_columns=["id"],
            ranges={"id": (1, 100)},
            patterns={"code": r"^[A-Z]+$"},
        )
        assert res["passed"] is True

    def test_validate_ranges_and_patterns_set_passed_false(self):
        validator = DataValidator()
        df = pd.DataFrame({"score": [10, 200], "code": ["AB", "123"]})

        range_res = validator.validate_ranges(df, {"score": (0, 100)})
        assert range_res["passed"] is False
        assert range_res["issues"][0]["count"] == 1

        pattern_res = validator.validate_string_patterns(df, {"code": r"^[A-Z]+$"})
        assert pattern_res["passed"] is False
        assert pattern_res["issues"][0]["count"] == 1

    def test_validate_types_detects_missing_and_mismatched_columns(self):
        validator = DataValidator()
        df = pd.DataFrame({"count": ["not_int"]})
        res = validator.validate_types(
            df, {"count": "numeric", "missing_col": "string"}
        )
        assert res["passed"] is False
        assert len(res["issues"]) == 2


class TestRuleSetAndTransformer:
    def test_ruleset_handles_nulls_and_vectorized_dataframe(self):
        rules = RuleSet("test")
        rules.add_not_null_rule("id")
        rules.add_range_rule("age", 0, 120)
        rules.add_pattern_rule("code", r"^[A-Z]{2}$")

        df = pd.DataFrame(
            {
                "id": ["1", None, "3"],
                "age": [25, None, 150],
                "code": ["US", "CA", "invalid"],
            }
        )
        report = rules.validate_dataframe(df)
        assert report["valid_rows"] == 1
        assert report["invalid_rows"] == 2

    def test_transformer_preserves_nulls_by_default(
        self, temp_checkpoint_dir, temp_dlq_dir
    ):
        transformer = DataTransformer(
            dlq=DeadLetterQueue(dlq_dir=str(temp_dlq_dir)),
            checkpoint_mgr=CheckpointManager(
                checkpoint_dir=str(temp_checkpoint_dir)
            ),
        )
        df = pd.DataFrame({"id": [1, 2], "citation_count": [10, None]})

        cleaned = transformer.clean_data(df)
        assert pd.isna(cleaned.loc[1, "citation_count"])

    def test_transformer_validate_data_with_rules(
        self, temp_checkpoint_dir, temp_dlq_dir
    ):
        transformer = DataTransformer(
            dlq=DeadLetterQueue(dlq_dir=str(temp_dlq_dir)),
            checkpoint_mgr=CheckpointManager(
                checkpoint_dir=str(temp_checkpoint_dir)
            ),
        )
        rules = RuleSet("patents")
        rules.add_not_null_rule("id")

        df = pd.DataFrame({"id": ["A", None, "C"]})
        report = transformer.validate_data(
            df, rules=rules, key_columns=["id"], expected_types={"id": "string"}
        )
        assert report["total_rows"] == 3
        assert report["valid_rows"] == 2
        assert report["quality_score"] < 100.0
