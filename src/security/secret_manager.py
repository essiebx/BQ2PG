"""Google Cloud Secret Manager integration with graceful fallback."""

import json
import logging
import os
from types import SimpleNamespace
from typing import Any, Dict, Optional

try:
    from google.cloud import secretmanager
except ImportError:  # pragma: no cover - allows unit tests to patch SecretManagerServiceClient
    secretmanager = SimpleNamespace(SecretManagerServiceClient=None)

logger = logging.getLogger(__name__)


class SecretManager:
    """Wrapper around Google Cloud Secret Manager with env fallback."""

    def __init__(self, project_id: Optional[str]):
        self.project_id = project_id
        self._client: Any = None
        logger.info(f"Initialized SecretManager for project: {project_id}")

    @property
    def client(self) -> Any:
        """Lazily initialize the Secret Manager client."""
        if self._client is None:
            if secretmanager.SecretManagerServiceClient is None:
                raise ImportError(
                    "google-cloud-secret-manager is required to access GCP secrets"
                )
            self._client = secretmanager.SecretManagerServiceClient()
        return self._client

    def get_secret(self, secret_id: str, version: str = "latest") -> str:
        """Retrieve a secret string from Google Cloud Secret Manager."""
        if not self.project_id:
            raise ValueError("project_id must be set to retrieve secrets")

        name = f"projects/{self.project_id}/secrets/{secret_id}/versions/{version}"
        try:
            response = self.client.access_secret_version(request={"name": name})
            return response.payload.data.decode("utf-8")
        except Exception as e:
            env_key = secret_id.upper().replace("-", "_")
            if env_key in os.environ:
                logger.warning(
                    f"Falling back to environment variable '{env_key}' for secret '{secret_id}'"
                )
                return os.environ[env_key]
            logger.error(f"Failed to access secret '{secret_id}': {e}")
            raise

    def get_secret_json(
        self, secret_id: str, version: str = "latest"
    ) -> Dict[str, Any]:
        """Retrieve and parse a JSON-encoded secret."""
        raw = self.get_secret(secret_id, version=version)
        return json.loads(raw)

    def get_database_credentials(self) -> Dict[str, Any]:
        """Retrieve PostgreSQL connection credentials from Secret Manager."""
        return {
            "host": self.get_secret("postgres-host"),
            "port": int(self.get_secret("postgres-port")),
            "database": self.get_secret("postgres-database"),
            "user": self.get_secret("postgres-user"),
            "password": self.get_secret("postgres-password"),
        }

    def get_bigquery_credentials(self) -> str:
        """Retrieve BigQuery service account JSON key from Secret Manager."""
        return self.get_secret("bigquery-service-account-key")
