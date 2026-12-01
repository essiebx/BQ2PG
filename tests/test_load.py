"""Unit tests for PostgresLoader."""

from types import SimpleNamespace
from unittest.mock import MagicMock
import numpy as np
import pandas as pd

from src.load import PostgresLoader, format_pg_array_literal
from src.pipeline import CheckpointManager
from src.resilience import DeadLetterQueue, RetryPolicy


class TestPostgresLoader:
    def test_format_pg_array_literal(self):
        assert format_pg_array_literal(None) == "{}"
        assert format_pg_array_literal([]) == "{}"
        assert format_pg_array_literal(["Alice", 'Bob "Jr"']) == '{"Alice","Bob \\"Jr\\""}'
        assert format_pg_array_literal(np.array(["A", "B"])) == '{"A","B"}'

    def test_create_table_honors_drop_if_exists_flag(
        self, temp_checkpoint_dir, temp_dlq_dir
    ):
        mock_engine = MagicMock()
        mock_conn = MagicMock()
        mock_engine.begin.return_value.__enter__.return_value = mock_conn

        loader = PostgresLoader(
            checkpoint_mgr=CheckpointManager(checkpoint_dir=str(temp_checkpoint_dir)),
            dlq=DeadLetterQueue(dlq_dir=str(temp_dlq_dir)),
        )
        loader.engine = mock_engine

        schema = [SimpleNamespace(name="id", field_type="INT64", mode="REQUIRED")]
        assert loader.create_table("events", bq_schema=schema, drop_if_exists=False)
        executed_sql = " ".join(
            str(call.args[0]) for call in mock_conn.execute.call_args_list
        )
        assert "DROP TABLE" not in executed_sql
        assert 'CREATE TABLE IF NOT EXISTS "events"' in executed_sql

    def test_load_dataframe_fallback_and_close(
        self, temp_checkpoint_dir, temp_dlq_dir, monkeypatch
    ):
        mock_engine = MagicMock()
        # Simulate fallback when raw_connection doesn't match psycopg2 cursor
        del mock_engine.raw_connection

        called_to_sql = {}

        def fake_to_sql(self, name, con, **kwargs):
            called_to_sql["name"] = name
            called_to_sql["rows"] = len(self)
            called_to_sql["first_arr"] = self["inventor_names"].iloc[0]

        monkeypatch.setattr(pd.DataFrame, "to_sql", fake_to_sql)

        loader = PostgresLoader(
            checkpoint_mgr=CheckpointManager(checkpoint_dir=str(temp_checkpoint_dir)),
            dlq=DeadLetterQueue(dlq_dir=str(temp_dlq_dir)),
            retry_policy=RetryPolicy(max_retries=1, initial_delay=0.01),
        )
        loader.engine = mock_engine

        df = pd.DataFrame(
            {
                "publication_number": ["US-1"],
                "inventor_names": [["Jane Doe", "John Smith"]],
            }
        )
        assert loader.load_dataframe(df, "patents", job_id="j1") is True
        assert called_to_sql["name"] == "patents"
        assert called_to_sql["first_arr"] == '{"Jane Doe","John Smith"}'

        loader.close()
        mock_engine.dispose.assert_called_once()
        assert loader.engine is None
