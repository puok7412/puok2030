"""Independent policy helpers for cleanup orchestration and retry scheduling.

The caller verifies source proofs, current scope, corrections, Telegram rights
and permissions before every action. Never infer a restriction from a timeout.
"""
import time

RESTRICTION_CHANGE_REASONS = frozenset((
    "restriction_changed_in_telegram", "restriction_state_unavailable",
    "restriction_reconciled_at_startup",
))
NETWORK_FAILURES = ("network_timeout", "TimedOut", "NetworkError", "TimeoutError", "ConnectionError", "telegram_rate_limited")
RETRY_LIMIT = 3
RETRY_DELAYS = (30, 90, 240)


def content_cancelled(row):
    return bool(row.get("cancelled") and row.get("cancelled_reason") not in RESTRICTION_CHANGE_REASONS)


def restriction_changed(row):
    return bool(row.get("cancelled") and row.get("cancelled_reason") in RESTRICTION_CHANGE_REASONS)


def transient_partial(row):
    if (row.get("cancelled") or row.get("corrected_decision") or row.get("administrative_closure")
            or row.get("target_is_admin") or row.get("context_resolved_by")
            or row.get("pending_operation") or row.get("suppressed_restriction")):
        return False
    results = row.get("results", {})
    uncertain = row.get("uncertain_operations", {})
    # No blind replay of an API call whose result is unknown. A successful
    # delete followed by a failed permission lookup is safe to retry.
    reason = " ".join(str(row.get(k, "")) for k in ("restriction_failure", "failure_reason"))
    transient = any(value in reason for value in NETWORK_FAILURES)
    if not transient:
        return False
    return ((results.get("restrict") is not True and not uncertain.get("restrict")
             and not row.get("restriction_request_accepted"))
            or (results.get("delete") is not True and not uncertain.get("delete")))


def retry_available(row):
    return transient_partial(row) and row.get("network_retry_attempts", 0) < RETRY_LIMIT


def retry_due(row, now=None):
    return retry_available(row) and row.get("network_retry_at", 0) <= (time.time() if now is None else now)


def defer_retry(row, now=None):
    n = row.get("network_retry_attempts", 0)
    if retry_available(row):
        row["network_retry_at"] = (time.time() if now is None else now) + RETRY_DELAYS[n]
        return True
    row.pop("network_retry_at", None)
    return False
