import logging
import os
import socket
import sys
import time
from logging.handlers import RotatingFileHandler

from app.config import get_settings


def configure_logging(service: str) -> None:
    """Log to stdout and to a per-service, per-replica rotating file in LOG_DIR."""
    settings = get_settings()
    worker = f"{service}-{socket.gethostname()}"
    formatter = logging.Formatter(
        f"%(asctime)s %(levelname)s [{worker}] %(name)s: %(message)s", "%Y-%m-%dT%H:%M:%S%z"
    )
    formatter.converter = time.gmtime  # UTC timestamps

    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if os.path.isdir(settings.log_dir) and os.access(settings.log_dir, os.W_OK):
        handlers.append(
            RotatingFileHandler(
                os.path.join(settings.log_dir, f"{worker}.log"),
                maxBytes=settings.log_max_bytes,
                backupCount=settings.log_backup_count,
            )
        )
    for handler in handlers:
        handler.setFormatter(formatter)
    logging.basicConfig(level=settings.log_level.upper(), handlers=handlers, force=True)
    # Third-party libraries are noisy at INFO.
    for noisy in ("httpx", "urllib3", "clickhouse_connect", "uvicorn.access"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    if len(handlers) == 1:
        logging.getLogger(__name__).warning("Log directory %s is not writable; logging to stdout only", settings.log_dir)
