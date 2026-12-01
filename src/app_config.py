import os
from pathlib import Path
from urllib.parse import quote_plus
from dotenv import load_dotenv

# Load environment variables
load_dotenv()


class Config:
    """Configuration management."""

    # BigQuery
    GOOGLE_CLOUD_PROJECT = os.getenv("GOOGLE_CLOUD_PROJECT", "")
    GOOGLE_APPLICATION_CREDENTIALS = os.getenv(
        "GOOGLE_APPLICATION_CREDENTIALS", "credentials/key.json"
    )

    # PostgreSQL
    POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
    POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
    POSTGRES_DB = os.getenv("POSTGRES_DB", "patents_db")
    POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
    POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

    # Pipeline
    DEFAULT_CHUNK_SIZE = int(os.getenv("DEFAULT_CHUNK_SIZE", "50000"))
    MAX_ROWS_PER_RUN = int(os.getenv("MAX_ROWS_PER_RUN", "1000000"))
    DEFAULT_SAMPLE_SIZE = int(os.getenv("DEFAULT_SAMPLE_SIZE", "10000"))
    MAX_CONCURRENT_JOBS = int(os.getenv("MAX_CONCURRENT_JOBS", "2"))
    JOB_DB_PATH = os.getenv("JOB_DB_PATH", "checkpoints/jobs.db")

    # API & Security
    API_HOST = os.getenv("API_HOST", "127.0.0.1")
    API_PORT = int(os.getenv("API_PORT", "5000"))
    API_SECURITY_TOKEN = os.getenv("API_SECURITY_TOKEN", "")
    ALLOW_PUBLIC_UNAUTH = (
        os.getenv("ALLOW_PUBLIC_UNAUTH", "false").lower() == "true"
    )
    CORS_ALLOWED_ORIGINS = os.getenv(
        "CORS_ALLOWED_ORIGINS", "http://localhost:5000,http://127.0.0.1:5000"
    )
    FRAME_ANCESTORS = os.getenv("FRAME_ANCESTORS", "")
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

    # Type Mappings
    TYPE_MAPPINGS = {
        "inventor_count": "Int64",
        "assignee_count": "Int64",
        "citation_count": "Int64",
        "filing_date": "datetime64[ns]",
        "publication_date": "datetime64[ns]",
    }

    @property
    def postgres_connection_string(self) -> str:
        """Build URL-encoded PostgreSQL connection string."""
        user = quote_plus(self.POSTGRES_USER)
        password = quote_plus(self.POSTGRES_PASSWORD)
        db = quote_plus(self.POSTGRES_DB)
        return (
            f"postgresql://{user}:{password}@"
            f"{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{db}"
        )

    def validate(self):
        """Validate configuration."""
        errors = []

        if not self.GOOGLE_CLOUD_PROJECT:
            errors.append("GOOGLE_CLOUD_PROJECT is required")

        creds_path = Path(self.GOOGLE_APPLICATION_CREDENTIALS)
        if not creds_path.exists():
            errors.append(f"Credentials file not found: {creds_path}")

        if not self.POSTGRES_PASSWORD:
            errors.append("POSTGRES_PASSWORD is required")

        return errors


# Global configuration instance
config = Config()
