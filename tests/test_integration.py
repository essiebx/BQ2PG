"""Integration tests covering mocked Extract -> Transform -> Load -> JobStore."""

from types import SimpleNamespace
from unittest.mock import MagicMock
import pandas as pd

from src.extract import BigQueryExtractor
from src.load import PostgresLoader
from src.pipeline import CheckpointManager, JobStore
from src.resilience import DeadLetterQueue, RetryPolicy
from src.transform import DataTransformer


class TestMockedPipelineIntegration:
    def test_extract_transform_load_flow(
        self, temp_dir, temp_checkpoint_dir, temp_dlq_dir, monkeypatch
    ):
        # 1. Mock BigQuery source returning 2 chunks
        mock_bq_client = MagicMock()
        mock_bq_client.get_table.return_value = SimpleNamespace(
            schema=[
                SimpleNamespace(name="id", field_type="INT64", mode="REQUIRED"),
                SimpleNamespace(name="title", field_type="STRING", mode="NULLABLE"),
            ],
            num_rows=3,
            num_bytes=512,
        )
        mock_iter = MagicMock()
        mock_iter.to_dataframe_iterable.return_value = [
            pd.DataFrame({"id": [1, 2], "title": ["Alpha", None]}),
            pd.DataFrame({"id": [3], "title": ["Beta"]}),
        ]
        mock_bq_client.list_rows.return_value = mock_iter

        cp_mgr = CheckpointManager(checkpoint_dir=str(temp_checkpoint_dir))
        dlq = DeadLetterQueue(dlq_dir=str(temp_dlq_dir))
        job_store = JobStore(db_path=str(temp_dir / "jobs.db"))

        extractor = BigQueryExtractor(
            client=mock_bq_client, checkpoint_mgr=cp_mgr, dlq=dlq
        )
        transformer = DataTransformer(checkpoint_mgr=cp_mgr, dlq=dlq)

        mock_engine = MagicMock()
        del mock_engine.raw_connection
        loaded_batches = []
        monkeypatch.setattr(
            pd.DataFrame,
            "to_sql",
            lambda self, name, con, **kw: loaded_batches.append(self.copy()),
        )

        loader = PostgresLoader(
            checkpoint_mgr=cp_mgr,
            dlq=dlq,
            retry_policy=RetryPolicy(max_retries=1, initial_delay=0.01),
        )
        loader.engine = mock_engine

        job_id = "integ-1"
        job_store.create_job(job_id, {"status": "running"})

        meta = extractor.get_table_metadata("proj.ds.items")
        assert loader.create_table("items", bq_schema=meta["schema"]) is True

        total = 0
        for _, df_chunk in extractor.extract_table_rows(
            "proj.ds.items", chunk_size=2, job_id=job_id
        ):
            res = transformer.process_pipeline(
                df_chunk, clean=True, validate=True, fill_strategy="none", job_id=job_id
            )
            assert loader.load_dataframe(res["data"], "items", job_id=job_id)
            total += len(res["data"])

        job_store.update_job(job_id, status="completed", rows_loaded=total, progress=100)
        final_job = job_store.get_job(job_id)

        assert final_job["status"] == "completed"
        assert final_job["rows_loaded"] == 3
        assert len(loaded_batches) == 2
        # Verify NULL in title was preserved (not mutated to empty string)
        assert pd.isna(loaded_batches[0].loc[1, "title"])
