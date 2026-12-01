"""API endpoint security, validation, and rate-limit tests."""

import pytest

pytest.importorskip("flask")
pytest.importorskip("flask_cors")
pytest.importorskip("flask_limiter")

from api import server  # noqa: E402
from src.app_config import config  # noqa: E402


class TestAPISecurityAndValidation:
    def test_auth_required_on_status_and_logs(self, monkeypatch, temp_dir):
        monkeypatch.setattr(config, "API_SECURITY_TOKEN", "secret-token")
        server.job_store.create_job("job-auth", {"status": "running"})
        server.job_store.append_log(
            "job-auth", "postgresql://user:supersecret@db:5432/app"
        )

        client = server.app.test_client()

        assert client.get("/api/migration-status/job-auth").status_code == 401
        assert client.get("/api/migration-logs/job-auth").status_code == 401

        res_status = client.get(
            "/api/migration-status/job-auth",
            headers={"X-API-Token": "secret-token"},
        )
        assert res_status.status_code == 200

        res_logs = client.get(
            "/api/migration-logs/job-auth",
            headers={"X-API-Token": "secret-token"},
        )
        assert res_logs.status_code == 200
        assert b"supersecret" not in res_logs.data
        assert b"postgresql://user:****@db:5432/app" in res_logs.data

    def test_start_migration_rejects_sql_injection_and_bad_limit(self, monkeypatch):
        monkeypatch.setattr(config, "API_SECURITY_TOKEN", "")
        client = server.app.test_client()

        bad_payload = {
            "credentials": {"project_id": "p1"},
            "bigquery": {
                "project_id": "p1",
                "dataset": "ds1",
                "table": "tbl1",
                "where_clause": "1=1 UNION SELECT * FROM secret",
            },
            "postgres": {"table": "target_tbl"},
        }
        res = client.post("/api/start-migration", json=bad_payload)
        assert res.status_code == 400

        bad_limit = {
            "credentials": {"project_id": "p1"},
            "bigquery": {
                "project_id": "p1",
                "dataset": "ds1",
                "table": "tbl1",
                "row_limit": "10; DROP TABLE x",
            },
            "postgres": {"table": "target_tbl"},
        }
        res2 = client.post("/api/start-migration", json=bad_limit)
        assert res2.status_code == 400

    def test_migration_status_exempt_from_rate_limit(self, monkeypatch):
        monkeypatch.setattr(config, "API_SECURITY_TOKEN", "")
        server.job_store.create_job("job-poll", {"status": "running"})
        client = server.app.test_client()

        for _ in range(60):
            res = client.get("/api/migration-status/job-poll")
            assert res.status_code == 200

    def test_health_endpoint(self):
        client = server.app.test_client()
        res = client.get("/api/health")
        assert res.status_code in (200, 503)
        data = res.get_json()
        assert "overall_status" in data
