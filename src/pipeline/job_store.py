"""Persistent SQLite-backed job and log store for migration tracking."""

from contextlib import contextmanager
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional


class JobStore:
    """Thread-safe SQLite store for migration job states and bounded logs."""

    def __init__(self, db_path: str = "checkpoints/jobs.db", max_logs_per_job: int = 2000):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.max_logs_per_job = max_logs_per_job
        self._lock = threading.Lock()
        self._init_db()

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._lock, self._connection() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS migration_jobs (
                    job_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    progress INTEGER NOT NULL DEFAULT 0,
                    rows_extracted INTEGER NOT NULL DEFAULT 0,
                    rows_loaded INTEGER NOT NULL DEFAULT 0,
                    rows_failed INTEGER NOT NULL DEFAULT 0,
                    message TEXT,
                    error TEXT,
                    started_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    extra_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS migration_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    log_line TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_logs_job_id ON migration_logs(job_id, id)"
            )

    def create_job(self, job_id: str, initial_state: Dict[str, Any]) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connection() as conn:
            conn.execute(
                """
                INSERT INTO migration_jobs (
                    job_id, status, progress, rows_extracted, rows_loaded,
                    rows_failed, message, error, started_at, updated_at, extra_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    initial_state.get("status", "running"),
                    int(initial_state.get("progress", 0)),
                    int(initial_state.get("rows_extracted", 0)),
                    int(initial_state.get("rows_loaded", 0)),
                    int(initial_state.get("rows_failed", 0)),
                    initial_state.get("message", ""),
                    initial_state.get("error"),
                    initial_state.get("started_at", now),
                    now,
                    json.dumps(
                        {
                            k: v
                            for k, v in initial_state.items()
                            if k
                            not in {
                                "status",
                                "progress",
                                "rows_extracted",
                                "rows_loaded",
                                "rows_failed",
                                "message",
                                "error",
                                "started_at",
                            }
                        },
                        default=str,
                    ),
                ),
            )

    def update_job(self, job_id: str, **fields: Any) -> None:
        if not fields:
            return
        allowed_cols = {
            "status",
            "progress",
            "rows_extracted",
            "rows_loaded",
            "rows_failed",
            "message",
            "error",
        }
        now = datetime.now(timezone.utc).isoformat()

        with self._lock, self._connection() as conn:
            row = conn.execute(
                "SELECT extra_json FROM migration_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            if row is None:
                return

            extra = json.loads(row["extra_json"]) if row["extra_json"] else {}
            set_clauses = ["updated_at = ?"]
            params: List[Any] = [now]

            for k, v in fields.items():
                if k in allowed_cols:
                    set_clauses.append(f"{k} = ?")
                    params.append(v)
                else:
                    extra[k] = v

            set_clauses.append("extra_json = ?")
            params.append(json.dumps(extra, default=str))
            params.append(job_id)

            conn.execute(
                f"UPDATE migration_jobs SET {', '.join(set_clauses)} WHERE job_id = ?",
                params,
            )

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock, self._connection() as conn:
            row = conn.execute(
                "SELECT * FROM migration_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                return None

            data: Dict[str, Any] = {
                "job_id": row["job_id"],
                "status": row["status"],
                "progress": row["progress"],
                "rows_extracted": row["rows_extracted"],
                "rows_loaded": row["rows_loaded"],
                "rows_failed": row["rows_failed"],
                "message": row["message"],
                "started_at": row["started_at"],
                "updated_at": row["updated_at"],
            }
            if row["error"] is not None:
                data["error"] = row["error"]
            if row["extra_json"]:
                data.update(json.loads(row["extra_json"]))
            return data

    def append_log(self, job_id: str, line: str) -> None:
        with self._lock, self._connection() as conn:
            conn.execute(
                "INSERT INTO migration_logs (job_id, log_line) VALUES (?, ?)",
                (job_id, line),
            )
            conn.execute(
                """
                DELETE FROM migration_logs
                WHERE job_id = ? AND id NOT IN (
                    SELECT id FROM migration_logs
                    WHERE job_id = ?
                    ORDER BY id DESC
                    LIMIT ?
                )
                """,
                (job_id, job_id, self.max_logs_per_job),
            )

    def get_logs(self, job_id: str) -> Optional[List[str]]:
        with self._lock, self._connection() as conn:
            exists = conn.execute(
                "SELECT 1 FROM migration_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if exists is None:
                return None

            rows = conn.execute(
                "SELECT log_line FROM migration_logs WHERE job_id = ? ORDER BY id ASC",
                (job_id,),
            ).fetchall()
            return [r["log_line"] for r in rows]
