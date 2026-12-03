"""
BQ2PG API Server - Flask backend for web-based BigQuery to PostgreSQL migration.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import wraps
import hmac
from pathlib import Path
import re
import sys
import uuid

from flask import Flask, jsonify, request, send_from_directory
from flask_cors import CORS
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
from google.cloud import bigquery
from google.oauth2 import service_account
import psycopg2
from sqlalchemy.engine import URL
from werkzeug.middleware.proxy_fix import ProxyFix

# Add project root to path so we can import from src/
project_root = Path(__file__).parent.parent
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.app_config import config  # noqa: E402
from src.extract import BigQueryExtractor  # noqa: E402
from src.load import PostgresLoader  # noqa: E402
from src.monitoring.health_check import (  # noqa: E402
    HealthCheckManager,
    MemoryHealthChecker,
)
from src.pipeline import CheckpointManager, JobStore  # noqa: E402
from src.resilience import CircuitBreaker, DeadLetterQueue, RetryPolicy  # noqa: E402
from src.schema_mapper import validate_pg_identifier  # noqa: E402
from src.transform import DataTransformer  # noqa: E402

app = Flask(__name__, static_folder="../frontend", static_url_path="")
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)

_allowed_origins = [
    origin.strip()
    for origin in config.CORS_ALLOWED_ORIGINS.split(",")
    if origin.strip()
]
CORS(app, origins=_allowed_origins or ["http://localhost:5000"])

# Security: Limit request body size to 5MB (protects against DoS)
app.config["MAX_CONTENT_LENGTH"] = 5 * 1024 * 1024

# Security: Rate Limiting
limiter = Limiter(
    app=app,
    key_func=get_remote_address,
    default_limits=["200 per day", "50 per hour"],
    storage_uri="memory://",
)

# Persistent thread-safe job/log store & bounded worker pool
job_store = JobStore(db_path=config.JOB_DB_PATH)
migration_executor = ThreadPoolExecutor(max_workers=config.MAX_CONCURRENT_JOBS)

_BQ_SEGMENT_RE = re.compile(r"^[a-zA-Z0-9_\-]+$")
_FORBIDDEN_WHERE_RE = re.compile(
    r"(--|/\*|\*/|;|\\|\b(?:drop|delete|insert|update|alter|create|"
    r"truncate|exec|execute|grant|revoke|merge|call|union|into|select)\b)",
    re.IGNORECASE,
)


@app.after_request
def add_security_headers(response):
    """Inject security headers into every response."""
    frame_ancestors = config.FRAME_ANCESTORS.strip()
    if frame_ancestors:
        frame_csp = f"frame-ancestors 'self' {frame_ancestors};"
    else:
        response.headers["X-Frame-Options"] = "DENY"
        frame_csp = "frame-ancestors 'none';"

    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-XSS-Protection"] = "1; mode=block"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; "
        "script-src 'self'; "
        "style-src 'self' https://fonts.googleapis.com; "
        "font-src 'self' https://fonts.gstatic.com; "
        "img-src 'self' data:; "
        f"{frame_csp}"
    )
    response.headers["Strict-Transport-Security"] = (
        "max-age=31536000; includeSubDomains"
    )
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    return response


def require_auth(f):
    """Require shared secret token via X-API-Token when API_SECURITY_TOKEN is set."""

    @wraps(f)
    def decorated(*args, **kwargs):
        token = config.API_SECURITY_TOKEN
        if not token:
            return f(*args, **kwargs)

        user_token = request.headers.get("X-API-Token", "")
        if not hmac.compare_digest(user_token, token):
            return (
                jsonify({"error": "Unauthorized: Invalid or missing security token"}),
                401,
            )
        return f(*args, **kwargs)

    return decorated


def validate_bq_identifier(name: str, allow_project_dot: bool = False) -> bool:
    """Validate a BigQuery identifier segment (or project.dataset when allowed)."""
    if not name or not isinstance(name, str):
        return False
    parts = name.split(".")
    max_parts = 2 if allow_project_dot else 1
    if len(parts) > max_parts or any(not p for p in parts):
        return False
    return all(bool(_BQ_SEGMENT_RE.match(p)) for p in parts)


def validate_db_identifier(name: str) -> bool:
    """Backwards-compatible identifier validator for tests/callers."""
    return validate_bq_identifier(name, allow_project_dot=True)


def _build_bq_table_ref(project_id: str, dataset: str, table: str) -> str:
    """Validate and construct a canonical BigQuery table reference."""
    if not validate_bq_identifier(project_id, allow_project_dot=False):
        raise ValueError("Invalid BigQuery project_id format")
    if not validate_bq_identifier(dataset, allow_project_dot=True):
        raise ValueError("Invalid BigQuery dataset format")
    if not validate_bq_identifier(table, allow_project_dot=False):
        raise ValueError("Invalid BigQuery table format")

    if "." in dataset:
        return f"{dataset}.{table}"
    return f"{project_id}.{dataset}.{table}"


def _parse_row_limit(raw_limit) -> int | None:
    """Validate optional row_limit as positive integer capped by MAX_ROWS_PER_RUN."""
    if raw_limit is None or raw_limit == "":
        return None
    try:
        limit = int(raw_limit)
    except (TypeError, ValueError) as exc:
        raise ValueError("row_limit must be a positive integer") from exc
    if limit < 1:
        raise ValueError("row_limit must be >= 1")
    return min(limit, config.MAX_ROWS_PER_RUN)


def _validate_where_clause(clause: str | None) -> bool:
    """Reject dangerous SQL patterns, comments, and subqueries in WHERE clauses."""
    if not clause:
        return True
    return not bool(_FORBIDDEN_WHERE_RE.search(clause))


def scrub_text(text_value: str) -> str:
    """Mask sensitive credentials, DSNs, and private keys in free-form strings."""
    if not isinstance(text_value, str):
        return str(text_value)

    scrubbed = re.sub(
        r"(postgresql(?:\+\w+)?://[^:\s/]+:)[^@\s]+(@)",
        r"\1****\2",
        text_value,
    )
    for key in [
        "password",
        "private_key",
        "client_email",
        "private_key_id",
        "token_uri",
    ]:
        scrubbed = re.sub(
            rf'("{key}"\s*:\s*")[^"]+(")', r"\1****\2", scrubbed, flags=re.IGNORECASE
        )
        scrubbed = re.sub(
            rf"('{key}'\s*:\s*')[^']+(')", r"\1****\2", scrubbed, flags=re.IGNORECASE
        )
    return scrubbed


def scrub_sensitive_data(data):
    """Recursively mask sensitive keys from dictionaries for safe logging/returning."""
    if not isinstance(data, dict):
        return scrub_text(data) if isinstance(data, str) else data

    sensitive_keys = {
        "credentials",
        "password",
        "private_key",
        "client_email",
        "token_uri",
        "private_key_id",
    }
    scrubbed = {}

    for k, v in data.items():
        if str(k).lower() in sensitive_keys:
            scrubbed[k] = "********"
        elif isinstance(v, dict):
            scrubbed[k] = scrub_sensitive_data(v)
        elif isinstance(v, list):
            scrubbed[k] = [
                scrub_sensitive_data(i) if isinstance(i, (dict, str)) else i
                for i in v
            ]
        elif isinstance(v, str):
            scrubbed[k] = scrub_text(v)
        else:
            scrubbed[k] = v
    return scrubbed


@app.route("/")
def index():
    """Serve the main web UI."""
    return send_from_directory(app.static_folder, "index.html")


@app.route("/api/health", methods=["GET"])
@limiter.exempt
def health_check():
    """Return runtime health check report."""
    manager = HealthCheckManager()
    manager.register_checker(MemoryHealthChecker())
    report = manager.get_health_report()
    status_code = 200 if report["overall_status"] in ("healthy", "degraded") else 503
    return jsonify(report), status_code


@app.route("/api/validate-credentials", methods=["POST"])
@require_auth
@limiter.limit("10 per minute")
def validate_credentials():
    """Validate Google Cloud credentials."""
    try:
        data = request.get_json(silent=True) or {}
        credentials = data.get("credentials")

        if not credentials or not isinstance(credentials, dict):
            return jsonify({"valid": False, "error": "No credentials provided"}), 400

        required_fields = ["type", "project_id", "private_key", "client_email"]
        missing = [f for f in required_fields if f not in credentials]

        if missing:
            return (
                jsonify(
                    {
                        "valid": False,
                        "error": f'Missing required fields: {", ".join(missing)}',
                    }
                ),
                400,
            )

        creds = service_account.Credentials.from_service_account_info(credentials)
        client = bigquery.Client(
            credentials=creds, project=credentials["project_id"]
        )
        list(client.list_datasets(max_results=1))

        return jsonify({"valid": True, "project_id": credentials["project_id"]})

    except Exception as e:
        return jsonify({"valid": False, "error": scrub_text(str(e))}), 400


@app.route("/api/test-bigquery", methods=["POST"])
@require_auth
@limiter.limit("20 per minute")
def test_bigquery():
    """Test BigQuery connection and fetch row count via metadata when available."""
    try:
        data = request.get_json(silent=True) or {}
        dataset = data.get("dataset")
        table = data.get("table")
        project_id = data.get("project_id")
        credentials = data.get("credentials")

        table_ref = _build_bq_table_ref(project_id, dataset, table)
        if not credentials:
            return jsonify({"success": False, "error": "Credentials required"}), 400

        creds = service_account.Credentials.from_service_account_info(credentials)
        client = bigquery.Client(credentials=creds, project=project_id)

        bq_table = client.get_table(table_ref)
        row_count = getattr(bq_table, "num_rows", None)
        if row_count is None:
            query = f"SELECT COUNT(*) as count FROM `{table_ref}`"
            result = client.query(query).result()
            row_count = list(result)[0]["count"]

        return jsonify(
            {
                "success": True,
                "row_count": row_count,
                "table": table_ref,
            }
        )

    except Exception as e:
        return jsonify({"success": False, "error": scrub_text(str(e))}), 400


@app.route("/api/estimate-cost", methods=["POST"])
@require_auth
@limiter.limit("20 per minute")
def estimate_cost():
    """Dry-run estimate BigQuery bytes scanned and cost before migration."""
    try:
        data = request.get_json(silent=True) or {}
        credentials = data.get("credentials")
        project_id = data.get("project_id")
        dataset = data.get("dataset")
        table = data.get("table")
        where_clause = data.get("where_clause")

        table_ref = _build_bq_table_ref(project_id, dataset, table)
        if not _validate_where_clause(where_clause):
            return (
                jsonify(
                    {
                        "success": False,
                        "error": "WHERE clause contains forbidden SQL patterns",
                    }
                ),
                400,
            )

        extractor = BigQueryExtractor()
        extractor.connect(credentials_info=credentials, project_id=project_id)
        query = f"SELECT * FROM `{table_ref}`"
        if where_clause:
            query += f" WHERE {where_clause}"

        bytes_processed, cost_usd = extractor.estimate_cost(query)
        return jsonify(
            {
                "success": True,
                "bytes_processed": bytes_processed,
                "estimated_cost_usd": round(cost_usd, 6),
                "table": table_ref,
            }
        )
    except Exception as e:
        return jsonify({"success": False, "error": scrub_text(str(e))}), 400


@app.route("/api/test-postgres", methods=["POST"])
@require_auth
@limiter.limit("20 per minute")
def test_postgres():
    """Test PostgreSQL connection."""
    conn = None
    cursor = None
    try:
        data = request.get_json(silent=True) or {}
        port = int(data.get("port") or 5432)

        conn = psycopg2.connect(
            host=data.get("host"),
            port=port,
            database=data.get("database"),
            user=data.get("user"),
            password=data.get("password"),
        )
        cursor = conn.cursor()
        cursor.execute("SELECT version();")
        version = cursor.fetchone()[0]

        return jsonify({"success": True, "version": version})

    except Exception as e:
        return jsonify({"success": False, "error": scrub_text(str(e))}), 400
    finally:
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()


@app.route("/api/start-migration", methods=["POST"])
@require_auth
@limiter.limit("5 per minute")
def start_migration():
    """Validate configuration and enqueue a background migration job."""
    try:
        data = request.get_json(silent=True) or {}
        if not isinstance(data, dict):
            return jsonify({"error": "Invalid JSON payload"}), 400

        bq_cfg = data.get("bigquery") or {}
        pg_cfg = data.get("postgres") or {}
        if not data.get("credentials"):
            return jsonify({"error": "Missing BigQuery credentials"}), 400

        # Pre-validate identifiers and constraints synchronously before spawning job
        _build_bq_table_ref(
            bq_cfg.get("project_id", ""),
            bq_cfg.get("dataset", ""),
            bq_cfg.get("table", ""),
        )
        _parse_row_limit(bq_cfg.get("row_limit"))
        if not _validate_where_clause(bq_cfg.get("where_clause")):
            return (
                jsonify({"error": "WHERE clause contains forbidden SQL patterns"}),
                400,
            )
        validate_pg_identifier(pg_cfg.get("table", "patents"))

        job_id = str(uuid.uuid4())
        job_store.create_job(
            job_id,
            {
                "status": "running",
                "progress": 0,
                "rows_extracted": 0,
                "rows_loaded": 0,
                "rows_failed": 0,
                "message": "Starting migration...",
                "started_at": datetime.now(timezone.utc).isoformat(),
            },
        )

        migration_executor.submit(run_migration, job_id, data)
        return jsonify({"job_id": job_id})

    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        return jsonify({"error": scrub_text(str(e))}), 500


@app.route("/api/migration-status/<job_id>", methods=["GET"])
@require_auth
@limiter.exempt
def migration_status(job_id):
    """Get migration job status."""
    job = job_store.get_job(job_id)
    if job is None:
        return jsonify({"error": "Job not found"}), 404

    return jsonify(scrub_sensitive_data(job))


@app.route("/api/migration-logs/<job_id>", methods=["GET"])
@require_auth
def get_migration_logs(job_id):
    """Get sanitized migration job logs."""
    logs = job_store.get_logs(job_id)
    if logs is None:
        return jsonify({"error": "Job not found"}), 404

    safe_logs = "\n".join(scrub_text(line) for line in logs)
    return safe_logs, 200, {"Content-Type": "text/plain; charset=utf-8"}


def _build_pg_sqlalchemy_url(pg_config: dict):
    """Build a safely escaped SQLAlchemy PostgreSQL URL."""
    return URL.create(
        "postgresql+psycopg2",
        username=pg_config["user"],
        password=pg_config["password"],
        host=pg_config["host"],
        port=int(pg_config.get("port") or 5432),
        database=pg_config["database"],
    )


def _resolve_total_rows(
    extractor: BigQueryExtractor,
    table_ref: str,
    table_meta: dict,
    where_clause: str | None,
    row_limit: int | None,
) -> int:
    """Compute bounded target row count from table metadata or filtered count query."""
    if where_clause:
        count_query = f"SELECT COUNT(*) as count FROM `{table_ref}` WHERE {where_clause}"
        result = extractor.client.query(count_query).result()
        total_rows = int(list(result)[0]["count"])
    else:
        total_rows = int(table_meta.get("num_rows") or 0)

    if row_limit is not None:
        return min(total_rows, row_limit) if total_rows > 0 else row_limit
    return min(total_rows, config.MAX_ROWS_PER_RUN)


def _build_chunk_iterator(
    extractor: BigQueryExtractor,
    table_ref: str,
    query: str,
    where_clause: str | None,
    row_limit: int | None,
    chunk_size: int,
    start_index: int,
    job_id: str,
):
    """Create the appropriate chunk iterator for table streaming or filtered SQL."""
    if not where_clause:
        return extractor.extract_table_rows(
            table_ref,
            chunk_size=chunk_size,
            max_results=row_limit or config.MAX_ROWS_PER_RUN,
            job_id=job_id,
            start_index=start_index,
        )
    return extractor.extract(
        query,
        chunk_size=chunk_size,
        job_id=job_id,
        start_index=start_index,
    )


def _process_migration_chunk(
    job_id: str,
    chunk_num: int,
    df_chunk,
    target_table: str,
    primary_key: str | None,
    enable_cleaning: bool,
    enable_validation: bool,
    transformer: DataTransformer,
    loader: PostgresLoader,
) -> tuple[int, int]:
    """Transform (if enabled) and load a single chunk; return (loaded_rows, failed_rows)."""
    log(job_id, f"Processing chunk {chunk_num} ({len(df_chunk)} rows)")
    try:
        if enable_cleaning or enable_validation:
            pipeline_res = transformer.process_pipeline(
                df_chunk,
                clean=enable_cleaning,
                validate=enable_validation,
                deduplicate=enable_cleaning,
                fill_strategy="none",
                job_id=job_id,
            )
            df_chunk = pipeline_res["data"]

        success = loader.load_dataframe(
            df_chunk,
            target_table,
            if_exists="append",
            conflict_key=primary_key,
            job_id=job_id,
        )
        if success:
            log(job_id, f"Chunk {chunk_num} loaded successfully")
            return len(df_chunk), 0

        log(job_id, f"Chunk {chunk_num} failed to load")
        return 0, len(df_chunk)
    except Exception as e:
        log(job_id, f"Error loading chunk {chunk_num}: {scrub_text(str(e))}")
        return 0, len(df_chunk)


def _finalize_migration(
    job_id: str, total_extracted: int, total_loaded: int, total_failed: int
) -> None:
    """Persist final migration status and summary logs."""
    if total_failed > 0:
        err_msg = (
            f"Migration finished with {total_failed:,} failed rows "
            f"({total_loaded:,} loaded)"
        )
        log(job_id, f"ERROR: {err_msg}")
        update_status(
            job_id,
            status="failed",
            progress=100,
            rows_extracted=total_extracted,
            rows_loaded=total_loaded,
            rows_failed=total_failed,
            message=err_msg,
            error=err_msg,
        )
        return

    log(job_id, f"Migration complete! Loaded {total_loaded:,} rows")
    update_status(
        job_id,
        status="completed",
        progress=100,
        rows_extracted=total_extracted,
        rows_loaded=total_loaded,
        rows_failed=total_failed,
        message=f"Migration complete! {total_loaded:,} rows loaded",
    )


def _setup_destination_table(
    job_id: str,
    loader: PostgresLoader,
    target_table: str,
    bq_schema,
    pg_config: dict,
) -> None:
    """Prepare the destination PostgreSQL table."""
    update_status(job_id, message="Preparing destination table...")
    drop_table = bool(pg_config.get("drop_table", False))
    primary_key = pg_config.get("primary_key")
    if drop_table:
        log(job_id, f"Dropping table {target_table} if exists...")
    if not loader.create_table(
        target_table,
        bq_schema=bq_schema,
        primary_key=primary_key,
        drop_if_exists=drop_table,
    ):
        raise RuntimeError(f"Failed to create destination table {target_table}")
    log(job_id, f"Table {target_table} ready")


def _build_migration_query(
    table_ref: str, where_clause: str | None, row_limit: int | None
) -> str:
    """Build the BigQuery SQL query for extraction."""
    query = f"SELECT * FROM `{table_ref}`"
    if where_clause:
        query += f" WHERE {where_clause}"
    if row_limit is not None:
        query += f" LIMIT {row_limit}"
    return query


def _resolve_resume_offset(
    job_id: str, bq_config: dict, checkpoint_mgr: CheckpointManager
) -> int:
    """Look up prior extraction offset when resuming a job."""
    resume_job_id = bq_config.get("resume_from_job_id")
    if not resume_job_id:
        return 0
    recovery = checkpoint_mgr.get_recovery_point(f"extraction_{resume_job_id}")
    if recovery and "offset" in recovery:
        start_index = int(recovery["offset"])
        log(job_id, f"Resuming extraction from offset {start_index:,}")
        return start_index
    return 0


def run_migration(job_id: str, job_config: dict) -> None:
    """Execute migration with job-isolated resilience, schema inference, and cleanup."""
    loader = None
    try:
        log(job_id, f"Starting migration job {job_id}")
        update_status(job_id, message="Initializing components...")

        bq_config = job_config["bigquery"]
        pg_config = job_config["postgres"]
        table_ref = _build_bq_table_ref(
            bq_config["project_id"], bq_config["dataset"], bq_config["table"]
        )
        where_clause = bq_config.get("where_clause")
        if not _validate_where_clause(where_clause):
            raise ValueError("WHERE clause contains forbidden SQL patterns")

        row_limit = _parse_row_limit(bq_config.get("row_limit"))
        target_table = validate_pg_identifier(pg_config.get("table", "patents"))

        checkpoint_mgr = CheckpointManager()
        dlq = DeadLetterQueue(dlq_dir="dlq")
        extractor = BigQueryExtractor(
            retry_policy=RetryPolicy(max_retries=3, initial_delay=2),
            circuit_breaker=CircuitBreaker(failure_threshold=5, recovery_timeout=60),
            dlq=dlq,
            checkpoint_mgr=checkpoint_mgr,
        )
        if not extractor.connect(
            credentials_info=job_config["credentials"],
            project_id=bq_config["project_id"],
        ):
            raise RuntimeError("Failed to connect to BigQuery")

        table_meta = extractor.get_table_metadata(table_ref)
        query = _build_migration_query(table_ref, where_clause, row_limit)
        log(job_id, f"Query: {query}")

        total_rows = _resolve_total_rows(
            extractor, table_ref, table_meta, where_clause, row_limit
        )
        log(job_id, f"Total rows targeted: {total_rows:,}")

        log(job_id, "Connecting to PostgreSQL...")
        loader = PostgresLoader(
            connection_string=_build_pg_sqlalchemy_url(pg_config),
            retry_policy=RetryPolicy(max_retries=3, initial_delay=2),
            circuit_breaker=CircuitBreaker(failure_threshold=5, recovery_timeout=60),
            dlq=dlq,
            checkpoint_mgr=checkpoint_mgr,
        )
        if loader.engine is None:
            raise RuntimeError("Failed to connect to PostgreSQL")

        _setup_destination_table(
            job_id, loader, target_table, table_meta.get("schema") or None, pg_config
        )

        transformer = DataTransformer(dlq=dlq, checkpoint_mgr=checkpoint_mgr)
        chunk_size = min(
            int(bq_config.get("chunk_size") or config.DEFAULT_CHUNK_SIZE),
            config.DEFAULT_CHUNK_SIZE,
        )
        start_index = _resolve_resume_offset(job_id, bq_config, checkpoint_mgr)

        update_status(job_id, message="Extracting data from BigQuery...")
        chunk_iter = _build_chunk_iterator(
            extractor, table_ref, query, where_clause, row_limit, chunk_size, start_index, job_id
        )

        total_extracted = 0
        total_loaded = 0
        total_failed = 0
        enable_cleaning = bool(bq_config.get("enable_cleaning", False))
        enable_validation = bool(bq_config.get("enable_validation", False))
        primary_key = pg_config.get("primary_key")

        for chunk_num, df_chunk in chunk_iter:
            remaining = config.MAX_ROWS_PER_RUN - total_extracted
            if remaining <= 0:
                log(
                    job_id,
                    f"Reached MAX_ROWS_PER_RUN cap ({config.MAX_ROWS_PER_RUN:,}); stopping.",
                )
                break
            if len(df_chunk) > remaining:
                df_chunk = df_chunk.iloc[:remaining]

            loaded, failed = _process_migration_chunk(
                job_id,
                chunk_num,
                df_chunk,
                target_table,
                primary_key,
                enable_cleaning,
                enable_validation,
                transformer,
                loader,
            )
            total_loaded += loaded
            total_failed += failed
            total_extracted += len(df_chunk)

            progress = (
                min(99, int((total_extracted / total_rows) * 100))
                if total_rows > 0
                else 0
            )
            update_status(
                job_id,
                progress=progress,
                rows_extracted=total_extracted,
                rows_loaded=total_loaded,
                rows_failed=total_failed,
                message=f"Processing... {total_loaded:,} rows loaded",
            )

        _finalize_migration(job_id, total_extracted, total_loaded, total_failed)

    except Exception as e:
        safe_err = scrub_text(str(e))
        log(job_id, f"ERROR: {safe_err}")
        update_status(
            job_id,
            status="failed",
            message=f"Migration failed: {safe_err}",
            error=safe_err,
        )
    finally:
        if loader is not None:
            loader.close()


def update_status(job_id: str, **kwargs) -> None:
    """Update job status in persistent JobStore."""
    job_store.update_job(job_id, **kwargs)


def log(job_id: str, message: str) -> None:
    """Append scrubbed log line to persistent JobStore and stdout."""
    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    safe_log = scrub_text(f"[{timestamp}] {message}")
    job_store.append_log(job_id, safe_log)
    print(safe_log)


if __name__ == "__main__":
    if (
        config.API_HOST == "0.0.0.0"
        and not config.API_SECURITY_TOKEN
        and not config.ALLOW_PUBLIC_UNAUTH
    ):
        raise RuntimeError(
            "Refusing to bind 0.0.0.0 without API_SECURITY_TOKEN. "
            "Set API_SECURITY_TOKEN or use API_HOST=127.0.0.1."
        )

    print("=" * 60)
    print(" BlueQuery Migration Tool - API Server")
    print("=" * 60)
    print(f"Server starting at http://{config.API_HOST}:{config.API_PORT}")
    print("=" * 60)

    app.run(
        host=config.API_HOST,
        port=config.API_PORT,
        debug=False,
        threaded=True,
    )
