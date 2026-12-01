"""Credential rotation and validation."""

from datetime import datetime, timezone
import logging

logger = logging.getLogger(__name__)


class CredentialManager:
    """Manages credential lifecycle and rotation."""

    def __init__(self, secret_manager):
        """Initialize credential manager."""
        self.secret_manager = secret_manager
        self.rotation_days = 90
        self.last_rotation_check = None

    def check_credential_age(self, credential_id: str) -> tuple[bool, int]:
        """Check if credential needs rotation."""
        try:
            client = getattr(self.secret_manager, "client", None)
            if client is None or not getattr(self.secret_manager, "project_id", None):
                return False, -1

            name = (
                f"projects/{self.secret_manager.project_id}/secrets/"
                f"{credential_id}"
            )
            secret = client.get_secret(request={"name": name})

            if hasattr(secret, "create_time") and secret.create_time is not None:
                created = secret.create_time
                now = (
                    datetime.now(created.tzinfo)
                    if getattr(created, "tzinfo", None)
                    else datetime.now(timezone.utc).replace(tzinfo=None)
                )
                age_days = (now - created).days
                days_until_expiry = self.rotation_days - age_days
                needs_rotation = age_days > self.rotation_days

                if needs_rotation:
                    logger.warning(
                        f"Credential {credential_id} is {age_days} days old. "
                        "Rotation recommended."
                    )

                return needs_rotation, days_until_expiry
        except Exception as e:
            logger.error(f"Failed to check credential age: {e}")
            return False, -1

        return False, 0

    def validate_credentials(self) -> dict:
        """Validate all required credentials are present."""
        required_secrets = [
            "postgres-host",
            "postgres-port",
            "postgres-database",
            "postgres-user",
            "postgres-password",
            "bigquery-service-account-key",
        ]

        results = {}
        for secret_id in required_secrets:
            try:
                value = self.secret_manager.get_secret(secret_id)
                results[secret_id] = {
                    "present": bool(value),
                    "length": len(value) if value else 0,
                }
            except Exception as e:
                results[secret_id] = {
                    "present": False,
                    "error": str(e),
                }
                logger.error(f"Missing or invalid secret: {secret_id}")

        return results
