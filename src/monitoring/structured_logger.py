"""Structured logging for pipeline monitoring."""

import json
import logging
import sys
from typing import Any, Dict, Optional
from datetime import datetime, timezone


class StructuredFormatter(logging.Formatter):
    """Formats log records as structured JSON."""

    def format(self, record: logging.LogRecord) -> str:
        """Format log record as JSON."""
        log_obj = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }

        if record.exc_info and record.exc_info[0] is not None:
            log_obj["exception"] = {
                "type": record.exc_info[0].__name__,
                "message": str(record.exc_info[1]),
                "traceback": self.formatException(record.exc_info),
            }

        if hasattr(record, "extra_fields"):
            log_obj.update(record.extra_fields)

        return json.dumps(log_obj)


class StructuredLogger:
    """Provides structured logging interface."""

    def __init__(
        self, name: str, level: str = "INFO", log_file: Optional[str] = None
    ):
        """Initialize structured logger."""
        self.logger = logging.getLogger(name)
        self.logger.setLevel(getattr(logging, level.upper()))
        self.logger.propagate = False

        # Close and remove existing handlers before reconfiguring
        self.close()

        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(StructuredFormatter())
        self.logger.addHandler(console_handler)

        if log_file:
            file_handler = logging.FileHandler(log_file, encoding="utf-8")
            file_handler.setFormatter(StructuredFormatter())
            self.logger.addHandler(file_handler)

    def close(self) -> None:
        """Flush and close all attached log handlers."""
        for handler in list(self.logger.handlers):
            try:
                handler.flush()
                handler.close()
            finally:
                self.logger.removeHandler(handler)

    def info(self, message: str, **extra: Any) -> None:
        """Log info message."""
        self._log(logging.INFO, message, extra)

    def warning(self, message: str, **extra: Any) -> None:
        """Log warning message."""
        self._log(logging.WARNING, message, extra)

    def error(self, message: str, **extra: Any) -> None:
        """Log error message."""
        self._log(logging.ERROR, message, extra)

    def debug(self, message: str, **extra: Any) -> None:
        """Log debug message."""
        self._log(logging.DEBUG, message, extra)

    def _log(self, level: int, message: str, extra: Dict[str, Any]) -> None:
        """Internal logging method."""
        if extra:
            record = self.logger.makeRecord(
                self.logger.name,
                level,
                "",
                0,
                message,
                (),
                None,
            )
            record.extra_fields = extra
            self.logger.handle(record)
        else:
            self.logger.log(level, message)
