"""Shared progress plumbing for extract orchestrators."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import TypeAlias

from portolan_cli.extract.redacted_logging import redacting_logger

logger = redacting_logger(__name__)

MessageCallback: TypeAlias = Callable[[str, str], None]
"""Called as ``on_message(level, text)`` with a message for the user. See ``emit_message``."""

_LOG_LEVELS = {"warn": logging.WARNING, "error": logging.ERROR}


@dataclass
class ExtractionProgress:
    """Progress callback data for extraction."""

    layer_index: int
    total_layers: int
    layer_name: str
    status: str
    error: str | None = None
    attempt: int | None = None
    max_attempts: int | None = None
    feature_count: int | None = None


LayerProgressCallback: TypeAlias = Callable[[ExtractionProgress], None]
"""Called with the progress of each layer. See ``emit_progress``."""


def emit_progress(
    on_progress: LayerProgressCallback | None,
    layer_index: int,
    total_layers: int,
    layer_name: str,
    status: str,
    error: str | None = None,
    *,
    attempt: int | None = None,
    max_attempts: int | None = None,
    feature_count: int | None = None,
) -> None:
    """Emit a progress event if a callback is provided."""
    if on_progress:
        on_progress(
            ExtractionProgress(
                layer_index=layer_index,
                total_layers=total_layers,
                layer_name=layer_name,
                status=status,
                error=error,
                attempt=attempt,
                max_attempts=max_attempts,
                feature_count=feature_count,
            )
        )


def emit_message(on_message: MessageCallback | None, level: str, text: str) -> None:
    """Hand a message for the user to ``on_message(level, text)``."""
    if on_message:
        on_message(level, text)
    else:
        logger.log(_LOG_LEVELS.get(level, logging.INFO), text)
