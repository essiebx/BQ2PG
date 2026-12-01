"""Unit tests for SQLite-backed JobStore."""

from src.pipeline.job_store import JobStore


class TestJobStore:
    def test_job_lifecycle_and_log_cap(self, temp_dir):
        store = JobStore(db_path=str(temp_dir / "jobs.db"), max_logs_per_job=3)
        store.create_job("job-1", {"status": "running", "message": "init"})

        store.update_job("job-1", progress=50, rows_loaded=100)
        job = store.get_job("job-1")
        assert job is not None
        assert job["progress"] == 50
        assert job["rows_loaded"] == 100

        for i in range(5):
            store.append_log("job-1", f"line {i}")

        logs = store.get_logs("job-1")
        assert logs == ["line 2", "line 3", "line 4"]
        assert store.get_job("nonexistent") is None
        assert store.get_logs("nonexistent") is None
