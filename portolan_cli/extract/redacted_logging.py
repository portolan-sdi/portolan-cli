"""Keep credentials out of the log records of an extraction, for any handler."""

from __future__ import annotations

import logging

from portolan_cli.utils import redact_credentials

# The loggers of the HTTP clients that put a URL in a record. A filter of a parent logger
# does not see the records of its children, so each logger is listed.
_CLIENT_LOGGERS = (
    "geoparquet_io",
    "httpcore.connection",
    "httpcore.http11",
    "httpcore.http2",
    "httpcore.proxy",
    "httpx",
    "owslib.feature.wfs100",
    "owslib.feature.wfs110",
    "owslib.feature.wfs200",
    "urllib3.connection",
    "urllib3.connectionpool",
    "urllib3.poolmanager",
    "urllib3.util.retry",
)


def _redact(record: logging.LogRecord) -> bool:
    """Remove each URL credential from a record. Keep the record as it is when it has none."""
    message = record.getMessage()
    clean = redact_credentials(message)
    if clean != message:
        record.msg, record.args = clean, None
    if record.exc_info and not record.exc_text:
        # A formatter prints this text in place of the traceback.
        record.exc_text = redact_credentials(logging.Formatter().formatException(record.exc_info))
    return True


def redacting_logger(name: str) -> logging.Logger:
    """Return the logger, with a filter that removes URL credentials."""
    logger = logging.getLogger(name)
    logger.addFilter(_redact)
    return logger


def redact_client_logs() -> None:
    """Remove URL credentials from the records of each HTTP client that an extractor uses."""
    for name in _CLIENT_LOGGERS:
        redacting_logger(name)
