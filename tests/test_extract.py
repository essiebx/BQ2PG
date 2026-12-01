"""Unit tests for BigQueryExtractor."""

from unittest.mock import MagicMock
import pandas as pd

from src.extract import BigQueryExtractor
from src.pipeline import CheckpointManager
from src.resilience import DeadLetterQueue


class TestBigQueryExtractor:
    def test_extract_chunks_and_saves_job_checkpoint(
        self, temp_checkpoint_dir, temp_dlq_dir
    ):
        mock_client = MagicMock()
        mock_job = MagicMock()
        mock_row_iter = MagicMock()
        df1 = pd.DataFrame({"id": [1, 2]})
        df2 = pd.DataFrame({"id": [3]})
        mock_row_iter.to_dataframe_iterable.return_value = [df1, df2]
        mock_job.result.return_value = mock_row_iter
        mock_client.query.return_value = mock_job

        cp_mgr = CheckpointManager(checkpoint_dir=str(temp_checkpoint_dir))
        extractor = BigQueryExtractor(
            client=mock_client,
            checkpoint_mgr=cp_mgr,
            dlq=DeadLetterQueue(dlq_dir=str(temp_dlq_dir)),
        )

        chunks = list(
            extractor.extract(
                "SELECT id FROM `proj.ds.tbl`",
                chunk_size=2,
                job_id="job-123",
                start_index=10,
            )
        )

        assert len(chunks) == 2
        assert extractor.extraction_count == 3
        recovery = cp_mgr.get_recovery_point("extraction_job-123")
        assert recovery["offset"] == 13
        assert recovery["rows_extracted"] == 3

    def test_extract_table_rows_uses_list_rows(
        self, temp_checkpoint_dir, temp_dlq_dir
    ):
        mock_client = MagicMock()
        mock_iter = MagicMock()
        mock_iter.to_dataframe_iterable.return_value = [
            pd.DataFrame({"id": [10, 20]})
        ]
        mock_client.list_rows.return_value = mock_iter

        extractor = BigQueryExtractor(
            client=mock_client,
            checkpoint_mgr=CheckpointManager(checkpoint_dir=str(temp_checkpoint_dir)),
            dlq=DeadLetterQueue(dlq_dir=str(temp_dlq_dir)),
        )
        chunks = list(extractor.extract_table_rows("proj.ds.tbl", chunk_size=100))
        assert len(chunks) == 1
        assert len(chunks[0][1]) == 2
        mock_client.list_rows.assert_called_once()

    def test_estimate_cost_calculates_usd(
        self, temp_checkpoint_dir, temp_dlq_dir
    ):
        mock_client = MagicMock()
        mock_job = MagicMock()
        mock_job.total_bytes_processed = 1024**4  # 1 TiB
        mock_client.query.return_value = mock_job

        extractor = BigQueryExtractor(
            client=mock_client,
            checkpoint_mgr=CheckpointManager(checkpoint_dir=str(temp_checkpoint_dir)),
            dlq=DeadLetterQueue(dlq_dir=str(temp_dlq_dir)),
        )
        bytes_proc, cost_usd = extractor.estimate_cost("SELECT 1")
        assert bytes_proc == 1024**4
        assert cost_usd == 5.0
