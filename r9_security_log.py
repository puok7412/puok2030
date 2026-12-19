"""Rate-limited diagnostics for best-effort security and UI operations."""

from __future__ import annotations

import logging
import re
from threading import Lock
from time import monotonic

_logger = logging.getLogger("ok.security")
_lock = Lock()
_recent: dict[str, tuple[float, int]] = {}
_BOT_TOKEN = re.compile(r"\b\d{5,}:[A-Za-z0-9_-]{20,}\b")
_CREDENTIAL = re.compile(
    r"(?i)\b(?:authorization|api[_-]?key|token|password|secret)\b\s*[:=]\s*[^\s,;]+"
)


def log_suppressed_exception(context: str, error: Exception, interval: float = 60.0) -> None:
    """Record a bounded, redacted failure reason at most once per context/window."""
    now = monotonic()
    with _lock:
        previous = _recent.get(context)
        if previous and now - previous[0] < interval:
            _recent[context] = (previous[0], previous[1] + 1)
            return
        repeats = previous[1] if previous else 0
        _recent[context] = (now, 0)
        if len(_recent) > 512:
            cutoff = now - max(interval, 60.0) * 2
            for key, (timestamp, _) in tuple(_recent.items()):
                if timestamp < cutoff:
                    _recent.pop(key, None)

    try:
        detail = str(error).replace("\r", " ").replace("\n", " ")
    except Exception:
        detail = "<unprintable exception>"
    detail = _BOT_TOKEN.sub("[redacted credential]", detail)
    detail = _CREDENTIAL.sub("[redacted credential]", detail)[:160]
    suffix = f"; {repeats} similar failures suppressed" if repeats else ""
    _logger.warning("Best-effort operation %s failed (%s): %s%s", context, type(error).__name__, detail, suffix)
