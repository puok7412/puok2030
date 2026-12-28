## =============================
# Imports
# =============================
import logging
import re
import time
import secrets
import html
import io
import json
import asyncio
import contextvars
import tempfile
import os
import sys
import copy
import math
import threading
import hashlib
import poll_options
import media_analysis
import telegram_state_files as state_files
from bot_reports import BotReports, DailyProtectionReports
from group_protection import GroupProtection, api_failure, decision_explanation
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple, Set, Any
from telegram.error import TelegramError

from fastapi import FastAPI, Request, HTTPException

from telegram import (
    Update,
    ChatPermissions,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    InputMediaPhoto,
    InputMediaVideo,
)
from telegram.constants import ParseMode, ChatType
from telegram.error import BadRequest, RetryAfter, NetworkError, TimedOut
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ChatMemberHandler,
    ContextTypes,
    filters,
)

# =============================
# Logging (Render/Uvicorn friendly)
# =============================
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s +03:00 | %(levelname)s | %(name)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    stream=sys.stdout,
)
logger = logging.getLogger("publisher")
logging.getLogger("httpx").setLevel(logging.WARNING)

# =============================
# Environment on Render
# =============================
TOKEN = os.getenv("TOKEN")
if not TOKEN:
    logger.error(
        "Missing TOKEN environment variable. Set it in Render → Settings → Environment."
    )
    raise RuntimeError("TOKEN is required")

WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "")
if not WEBHOOK_SECRET:
    raise RuntimeError("WEBHOOK_SECRET must be explicitly configured")
WEBHOOK_HEADER_SECRET = (
    os.getenv("WEBHOOK_HEADER_SECRET")
    or hashlib.sha256(WEBHOOK_SECRET.encode("utf-8")).hexdigest()
)
if not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", WEBHOOK_HEADER_SECRET):
    raise RuntimeError("WEBHOOK_HEADER_SECRET has invalid characters or length")

BASE_URL = os.getenv("RENDER_EXTERNAL_URL") or os.getenv("PUBLIC_URL")
PORT = int(os.getenv("PORT", "10000"))
SETUP_KEY = os.getenv("SETUP_KEY", WEBHOOK_SECRET)


class _SafeOperationalLog(logging.Filter):
    """Redact before formatting; bounded counts instead of repeated log floods."""

    def __init__(self):
        super().__init__()
        self.repeats = {}

    def filter(self, record):
        if getattr(record, "_campaign_sanitized", False):
            return True
        text = record.getMessage()
        if record.name == "uvicorn.access" and isinstance(record.args, tuple) and len(record.args) == 5:
            _, method, path, _, status = record.args
            route = str(path).split("?", 1)[0]
            if str(status) == "200" and ((method in ("GET", "HEAD") and route in ("/", "/health"))
                    or (method == "POST" and route.startswith("/webhook/"))):
                return False
        text = re.sub(r"/webhook/[^\s?\"']+", "/webhook/[REDACTED]", text)
        text = re.sub(
            r"([?&](?:key|token|secret|setup_key|webhook_secret)=)[^&\s\"']+",
            r"\1[REDACTED]",
            text,
            flags=re.I,
        )
        for secret in (TOKEN, WEBHOOK_SECRET, WEBHOOK_HEADER_SECRET, SETUP_KEY):
            if secret:
                text = text.replace(secret, "[REDACTED]")
        text = re.sub(r"\b\d{6,}:[A-Za-z0-9_-]{20,}\b", "[REDACTED]", text)
        if record.exc_info:
            text += " error=" + record.exc_info[0].__name__
        record.exc_info = record.exc_text = None
        key = (record.name, record.levelno, re.sub(r"mid=-?\d+", "mid=*", text))
        now = time.monotonic()
        previous, count = self.repeats.get(key, (float("-inf"), 0))
        if record.levelno < logging.WARNING and not any(marker in text for marker in ("حماية_action", "حماية_decision", "security_shortcut_failed")) and now - previous < 60:
            self.repeats[key] = (previous, count + 1)
            return False
        if len(self.repeats) >= 512:
            self.repeats.pop(next(iter(self.repeats)))
        self.repeats[key] = (now, 0)
        suffix = f" suppressed={count}" if count else ""
        if (
            record.name == "uvicorn.access"
            and isinstance(record.args, tuple)
            and len(record.args) == 5
        ):
            path = re.sub(
                r"/webhook/[^\s?\"']+", "/webhook/[REDACTED]", str(record.args[2])
            )
            if path.startswith(("/ok-web/auth?", "/ok-web/oidc/callback?")):
                path = path.split("?", 1)[0] + "?[REDACTED]"
            path = re.sub(
                r"([?&](?:key|token|secret|setup_key|webhook_secret)=)[^&\s]+",
                r"\1[REDACTED]",
                path,
                flags=re.I,
            )
            for secret in (TOKEN, WEBHOOK_SECRET, WEBHOOK_HEADER_SECRET, SETUP_KEY):
                if secret:
                    path = path.replace(secret, "[REDACTED]")
            record.msg = record.msg + suffix
            record.args = (*record.args[:2], path, *record.args[3:])
        else:
            record.msg, record.args = text + suffix, ()
        record._campaign_sanitized = True
        return True


_SAFE_LOG_FILTER = _SafeOperationalLog()
for _log_target in [
    *logging.getLogger().handlers,
    logging.getLogger("uvicorn.access"),
    logging.getLogger("uvicorn.error"),
]:
    for _old_filter in list(_log_target.filters):
        if type(_old_filter).__name__ == "_SafeOperationalLog":
            _log_target.removeFilter(_old_filter)
    _log_target.addFilter(_SAFE_LOG_FILTER)
def _riyadh_log_time(timestamp):
    # logging.Formatter.converter receives LogRecord.created (seconds), but a
    # few wrappers pass the record itself. Coerce explicitly so Python 3.13
    # cannot leak a TypeError into each formatted log entry.
    if hasattr(timestamp, "created"):
        timestamp = timestamp.created
    return datetime.fromtimestamp(float(timestamp), ZoneInfo("Asia/Riyadh")).timetuple()


logging.Formatter.converter = staticmethod(_riyadh_log_time)
for _library_log in ("telegram", "httpx", "httpcore", "apscheduler"):
    logging.getLogger(_library_log).setLevel(logging.WARNING)

# ==== Concurrency defaults ====
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "5"))
PER_CHAT_TIMEOUT = int(os.getenv("PER_CHAT_TIMEOUT", "25"))
TELEGRAM_REMOTE_PERSISTENCE = os.getenv("TELEGRAM_REMOTE_PERSISTENCE", "0") == "1"

# قفل + طابع زمني لمنع النداءات المتقاربة
_WEBHOOK_LOCK = asyncio.Lock()
_LAST_SET_TS = 0.0
_WEBHOOK_HEADER_BOUND = False

# =============================
# FastAPI & Telegram
# =============================
app = FastAPI()
application = ApplicationBuilder().token(TOKEN).update_queue(asyncio.Queue(maxsize=256)).build()

# =============================
# Time helpers (KSA)
# =============================
KSA_TZ = timezone(timedelta(hours=3))
GRANT_TTL_MINUTES = 30

# أعلى الملف مرة واحدة:
_SAVE_LOCK = threading.RLock()
_SAVE_TASK = None
_STATE_WRITES_ALLOWED = True
_LAST_FILE_CHECKPOINT = None
_PERSIST_EXTRAS = {}
_BACKGROUND_TASKS = set()
_SERVICE_TASKS = set()
_CAMPAIGN_SYNC_LOCKS = {}
_SINGLE_SYNC_LOCKS = {}
_DIRTY_SINGLE_MESSAGES = set()
_DIRTY_CAMPAIGNS = set()
_UNAVAILABLE_KEYBOARDS = set()
_REBROADCAST_JOBS = {}
_RUNNING_REBROADCASTS = set()
_PUBLISHING_USERS = set()
_STARTED = False
_HANDLERS_REGISTERED = False
_BACKUP_LOCK = asyncio.Lock()
_STATE_META = {}
_HAS_TRUSTED_STATE = False
_LAST_BACKUP_RESULT = {}
_LAST_RELEASE_RESULT = {}
OK_IDENTITY = "OK | مركز إدارة النشر وحماية المحتوى"
_LAST_RESTORE_RESULT = {}
_TRANSFER_PREPARING = False
_BACKUP_CHECK_JOB = None
_REMOTE_ARM_PENDING = False
_REMOTE_CHECKPOINT_DEFERRED = contextvars.ContextVar(
    "remote_checkpoint_deferred", default=False
)
_REMOTE_CHECKPOINT_REASON = contextvars.ContextVar(
    "remote_checkpoint_reason", default="automatic"
)
_BACKUP_RETRY_DELAYS = (300, 900, 2700)
PROTECTION_CHECKPOINT_COALESCE_SECONDS = 180
_KEYBOARD_EDIT_LOCK = asyncio.Lock()
_KEYBOARD_RESYNC_LOCK = asyncio.Lock()
_KEYBOARD_CONFIRMED = {}
_KEYBOARD_DEFERRED = {}
_POLL_DISPLAY_CONFIRMED = {}
_CAMPAIGN_KEYBOARD_RETRY_AT = {}
_KEYBOARD_NEXT_AT = 0.0
_KEYBOARD_CHAT_NEXT_AT = {}
_KEYBOARD_NOW = time.monotonic
_KEYBOARD_SLEEP = asyncio.sleep
_KEYBOARD_EDIT_INTERVAL = 0.6
_KEYBOARD_CHAT_INTERVAL = 3.1
_KEYBOARD_RETRY_LIMIT = 2
_KEYBOARD_PRIORITY_CAMPAIGN = 1796777116090
_ADMIN_PANEL_SESSIONS = {}
_ADMIN_ACCESS_PENDING = set()
_ADMIN_DENIED = "غير مصرح لك بالدخول إلى لوحة الإدارة، يرجى مراجعة إدارة البوت."


def _configured_owner_ids():
    values = re.split(r"[\s,]+", os.getenv("BOT_OWNER_IDS", "").strip())
    try:
        owners = {int(value) for value in values if value}
    except ValueError:
        raise RuntimeError(
            "BOT_OWNER_IDS must contain numeric Telegram user IDs"
        ) from None
    if any(uid <= 0 for uid in owners):
        raise RuntimeError("BOT_OWNER_IDS must contain positive user IDs")
    return frozenset(owners)


# Global authority is intentionally fixed to the two owner accounts approved
# for this deployment; environment additions never grant a third identity.
BOT_OWNER_IDS = frozenset({1543083749, 7300565709})
# The two system principals have identical authority; only the displayed role
# differs (owner vs system manager).  Security delegates may also enter the
# security dashboard when they have an active protection_access grant; their
# actual groups/capabilities are still enforced by ProtectionConsole.allowed().
SECURITY_PANEL_OWNER_IDS = BOT_OWNER_IDS


def _is_security_panel_owner(user_id):
    try:
        uid = int(user_id)
    except (TypeError, ValueError):
        return False
    if uid in SECURITY_PANEL_OWNER_IDS:
        return True
    grants = global_settings.get("protection_access", {})
    grant = grants.get(str(uid), {}) if isinstance(grants, dict) else {}
    if isinstance(grant, dict) and grant.get("active") is True:
        return True
    delegate = _admin_delegates().get(str(uid))
    return (isinstance(delegate, dict) and delegate.get("active") is True
            and delegate.get("protection_central", True) is True)
_SAVE_DEBOUNCE = float(
    os.getenv("SAVE_DEBOUNCE_SEC", "1.0")
)  # يمكنك ضبطها مثلاً إلى 0.3


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def ksa_time(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(KSA_TZ).strftime("%Y-%m-%d %H:%M")


PANEL_MAIN = "panel_main"
PANEL_WAIT_REACTION_PROMPT = "panel_wait_reaction_prompt"
panel_state: Dict[int, str] = {}
_ACTIVE_ADMIN_UI = {}  # user_id -> (chat_id, message_id); routing state only

# =============================
# Persistence & Panel constants
# =============================
OK_ADMIN_SECRET_REGEX = r"(?i)^\s*ok2030x\s*$"  # Private admin panel, case-insensitive
OK_ONLY_REGEX = r"(?i)^\s*ok\s*$"  # يطابق ok فقط

BACKUP_FILENAME = "puok-backup.json"  # اسم واضح للملف داخل تيليجرام

# النسخ اليدوي والفحص اليومي يستخدمان نفس مسار النسخ إلى مجموعة تيليجرام

try:
    TG_BACKUP_CHAT_ID = int((os.getenv("TG_BACKUP_CHAT_ID", "0") or "0").strip())
except Exception:
    TG_BACKUP_CHAT_ID = 0

# مهدئ لضغط زر النسخ اليدوي لتفادي الضغط المزدوج

# مسار الحفظ (قابل للكتابة على Render)
STATE_PATH = os.getenv("STATE_PATH", "/tmp/publisher_state.json")

# Voting controls are attached to the publication itself. Legacy prompt mappings
# remain readable so old backups and historical message associations are safe.
REACTIONS_ATTACH_MODE = "base_only"

# باكِتات تستخدم مفاتيح tuple وتحتاج تحويلًا خاصًا وقت الحفظ/التحميل
_TUPLEKEY_BUCKETS = {
    "reactions_counters": True,
    "campaign_base_msg": True,
    "message_to_campaign": True,
    "reaction_prompt_messages": True,
    "reaction_style_by_message": True,  # جديد: نمط الإيموجي لكل رسالة مستقلة
}

# القوائم/القواميس التي نحفظها على القرص
_PERSIST_BUCKETS = [
    "global_settings",
    "admin_settings",
    "group_permissions",
    "known_chats",
    "known_chats_admins",
    "sessions",
    "temp_grants",
    "reactions_counters",
    "campaign_messages",
    "campaign_base_msg",
    "message_to_campaign",
    "campaign_prompt_msgs",
    "campaign_counters",
    "active_rebroadcasts",
    "panel_state",
    "start_tokens",  # مهم للتصريح المؤقت عبر /ok
    "campaign_styles",  # جديد: نمط التفاعلات لكل حملة
    "reaction_prompt_messages",
    "reaction_style_by_message",  # جديد: نمط التفاعلات لكل رسالة (خارج الحملات)
    "campaign_access",
]
_RELEASE_REQUIRED_BUCKETS = frozenset(_PERSIST_BUCKETS) - {
    "panel_state",
    "campaign_access",
    "reaction_prompt_messages",
}

# حاوية نمط التفاعلات لكل حملة (thumbs/faces/hearts)
campaign_styles: Dict[int, str] = globals().get("campaign_styles", {})
globals()["campaign_styles"] = campaign_styles  # تأكيد التوفّر عالميًا

# حاوية نمط التفاعلات للرسائل غير المرتبطة بحملة: مفتاحها (chat_id, message_id)
reaction_style_by_message: Dict[Tuple[int, int], str] = globals().get(
    "reaction_style_by_message", {}
)
globals()["reaction_style_by_message"] = reaction_style_by_message
reaction_prompt_messages: Dict[Tuple[int, int], List[int]] = {}
campaign_access: Dict[int, Dict[str, Any]] = {}

# تأكيد توافر كل الحاويات كقواميس فارغة قبل load_state (وقائي)
for _b in _PERSIST_BUCKETS:
    if _b not in globals() or not isinstance(globals().get(_b), dict):
        globals()[_b] = {}


def _to_jsonable(obj):
    from dataclasses import is_dataclass

    if is_dataclass(obj):
        # vars preserves dynamic session fields (style and preview message IDs).
        return _walk_to_jsonable(vars(obj))
    if isinstance(obj, set):
        items = [_walk_to_jsonable(v) for v in obj]
        items.sort(
            key=lambda value: json.dumps(value, sort_keys=True, ensure_ascii=False)
        )
        return {"__set__": True, "items": items}
    if isinstance(obj, datetime):
        dt = (
            obj.replace(tzinfo=timezone.utc)
            if obj.tzinfo is None
            else obj.astimezone(timezone.utc)
        )
        return {"__dt__": True, "iso": dt.isoformat()}
    return obj


def _from_jsonable(obj):
    from datetime import datetime

    if isinstance(obj, dict) and "__set__" in obj:
        return set(obj["items"])
    if isinstance(obj, dict) and "__dt__" in obj:
        return datetime.fromisoformat(obj["iso"])
    return obj


def _walk_to_jsonable(x):
    if type(x) in (str, int, float, bool, type(None)):
        return x
    if isinstance(x, dict):
        return {str(k): _walk_to_jsonable(v) for k, v in x.items()}
    if isinstance(x, (list, tuple)):
        return [_walk_to_jsonable(v) for v in x]
    return _to_jsonable(x)


def _walk_from_jsonable(x):
    if isinstance(x, dict):
        if x.get("__set__") is True:
            return set(_walk_from_jsonable(v) for v in x["items"])
        if x.get("__dt__") is True:
            return _from_jsonable(x)
        return {k: _walk_from_jsonable(v) for k, v in x.items()}
    if isinstance(x, list):
        return [_walk_from_jsonable(v) for v in x]
    return x


def save_state(*, sync: bool = False, remote: bool = True):
    """Coalesce ordinary saves; critical mutations use a durable atomic save.

    Snapshots and writes run together on the event loop, so an older worker
    cannot overwrite a newer synchronous save. A failed write keeps the old file.
    """
    global _SAVE_TASK
    if not _STATE_WRITES_ALLOWED:
        logger.error("State writes disabled: recovery has not succeeded")
        return False

    def write_now():
        global _HAS_TRUSTED_STATE, _LAST_FILE_CHECKPOINT
        temp_path = None
        started = time.perf_counter()
        try:
            with _SAVE_LOCK:
                data = build_persist_snapshot()
                absolute_path = os.path.abspath(STATE_PATH)
                metadata = data["_state_meta"]
                fingerprint = (
                    metadata["sha256"],
                    hashlib.sha256(
                        json.dumps(metadata, sort_keys=True, ensure_ascii=False).encode(
                            "utf-8"
                        )
                    ).hexdigest(),
                )
                if _LAST_FILE_CHECKPOINT and _LAST_FILE_CHECKPOINT[:2] == (
                    absolute_path,
                    fingerprint,
                ):
                    try:
                        current = os.stat(absolute_path)
                        signature = (
                            current.st_mtime_ns,
                            current.st_size,
                            current.st_ino,
                        )
                        if signature == _LAST_FILE_CHECKPOINT[2]:
                            if remote:
                                _request_remote_checkpoint()
                            return True
                    except OSError:
                        pass
                directory = os.path.dirname(os.path.abspath(STATE_PATH))
                os.makedirs(directory, exist_ok=True)
                fd, temp_path = tempfile.mkstemp(
                    prefix=".publisher-state-", suffix=".tmp", dir=directory
                )
                with os.fdopen(fd, "w", encoding="utf-8") as stream:
                    json.dump(data, stream, ensure_ascii=False, allow_nan=False)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temp_path, STATE_PATH)
                temp_path = None
                try:
                    current = os.stat(absolute_path)
                    _LAST_FILE_CHECKPOINT = (
                        absolute_path,
                        fingerprint,
                        (current.st_mtime_ns, current.st_size, current.st_ino),
                    )
                except OSError:
                    # Caching is optional; a completed atomic commit stays successful.
                    _LAST_FILE_CHECKPOINT = None
            _HAS_TRUSTED_STATE = True
            if remote:
                _request_remote_checkpoint()
            return True
        except Exception:
            logger.exception("save_state failed; previous state file retained")
            return False
        finally:
            elapsed = time.perf_counter() - started
            if elapsed >= 0.5:
                logger.warning("ok_state_save_slow duration_ms=%.0f", elapsed * 1000)
            if temp_path is not None:
                try:
                    os.unlink(temp_path)
                except OSError:
                    pass

    async def deferred_save():
        global _SAVE_TASK
        try:
            # A single bounded delay: continuous requests cannot starve saving.
            await asyncio.sleep(_SAVE_DEBOUNCE)
            write_now()
        finally:
            if _SAVE_TASK is asyncio.current_task():
                _SAVE_TASK = None

    if sync:
        if _SAVE_TASK is not None and not _SAVE_TASK.done():
            _SAVE_TASK.cancel()
        _SAVE_TASK = None
        return write_now()
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return write_now()
    if _SAVE_TASK is None or _SAVE_TASK.done():
        _SAVE_TASK = loop.create_task(deferred_save())
    return True


def _pack_tuple_keys(d: Dict, *, name: str = "") -> Dict[str, Any]:
    out = {}
    if not isinstance(d, dict):
        raise ValueError(f"Invalid tuple-key bucket {name}")
    for key, value in d.items():
        if isinstance(key, tuple) and len(key) == 2:
            a, b = key
        elif isinstance(key, str) and ("|" in key or "::" in key):
            a, b = key.split("|" if "|" in key else "::", 1)
        else:
            raise ValueError(f"Invalid tuple key in {name}")
        normalized = f"{int(str(a).strip())}|{int(str(b).strip())}"
        if normalized in out:
            raise ValueError(f"Colliding tuple keys in {name}")
        out[normalized] = value
    return out


def _unpack_tuple_keys(d: Dict[str, Any]) -> Dict[tuple, Any]:
    out: Dict[tuple, Any] = {}
    if not isinstance(d, dict):
        return out
    for k, v in d.items():
        try:
            if isinstance(k, tuple) and len(k) >= 2:
                a, b = k[0], k[1]
            elif isinstance(k, str):
                if "|" in k:
                    a, b = k.split("|", 1)
                elif "::" in k:
                    a, b = k.split("::", 1)
                else:
                    continue
            else:
                continue
            out[(int(str(a).strip()), int(str(b).strip()))] = v
        except Exception:
            continue
    return out


def _snapshot_digest(data):
    content = {key: value for key, value in data.items() if key != "_state_meta"}
    encoded = json.dumps(
        content,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _meaningful_digest(data):
    # Only copy the records we filter. canonical_sets below constructs a
    # fresh tree, so copying every knowledge entry twice is unnecessary.
    meaningful = {key: value for key, value in data.items()
                  if key not in ("_state_meta", "panel_state")}
    if isinstance(meaningful.get("admin_settings"), dict):
        meaningful["admin_settings"] = {
            key: {k: v for k, v in rec.items() if k != "logs"}
            if isinstance(rec, dict) else rec
            for key, rec in meaningful["admin_settings"].items()}
    excluded = {"picker_msg_id", "panel_msg_id", "preview_action_msg_id",
                "_published_chat_ids", "_delivery_incomplete_chats", "_publication_uncertain"}
    if isinstance(meaningful.get("sessions"), dict):
        meaningful["sessions"] = {
            key: {k: v for k, v in rec.items() if k not in excluded}
            if isinstance(rec, dict) else rec
            for key, rec in meaningful["sessions"].items()}

    def canonical_sets(value):
        if isinstance(value, dict):
            value = {key: canonical_sets(item) for key, item in value.items()}
            if value.get("__set__") is True:
                value["items"] = sorted(
                    value["items"],
                    key=lambda item: json.dumps(
                        item, sort_keys=True, ensure_ascii=False
                    ),
                )
            return value
        if isinstance(value, list):
            return [canonical_sets(item) for item in value]
        return value

    return _snapshot_digest(canonical_sets(meaningful))


def _backup_tracking():
    return _STATE_META.setdefault("backup", {})


def _finish_upload_intent(tracker, confirmed_sha256):
    intent = tracker.pop("upload_intent", None)
    if intent and intent["sha256"] != confirmed_sha256:
        history = tracker.setdefault("uncertain_uploads", [])
        if not any(item["sha256"] == intent["sha256"] for item in history):
            history.append(copy.deepcopy(intent))


def _snapshot_metadata(data, *, verify=False):
    meta = copy.deepcopy(data.get("_state_meta", {}))
    if not meta:
        return {}
    if (
        not isinstance(meta, dict)
        or meta.get("schema") != 2
        or not isinstance(meta.get("lineage"), str)
        or not meta["lineage"]
        or not isinstance(meta.get("revision"), int)
        or isinstance(meta["revision"], bool)
        or meta["revision"] < 1
    ):
        raise ValueError("Invalid backup revision metadata")
    if verify:
        if not secrets.compare_digest(
            str(meta.get("sha256", "")), _snapshot_digest(data)
        ):
            raise ValueError("Backup integrity check failed")
        if not all(bucket in data for bucket in _PERSIST_BUCKETS):
            raise ValueError("Versioned backup is missing required state buckets")
    return meta


def build_persist_snapshot() -> Dict[str, Any]:
    """The existing JSON backup format, with additive revision/integrity metadata."""
    global _STATE_META
    data = copy.deepcopy(_PERSIST_EXTRAS)
    for bucket in _PERSIST_BUCKETS:
        value = globals()[bucket]
        if bucket in _TUPLEKEY_BUCKETS:
            value = _pack_tuple_keys(value, name=bucket)
        data[bucket] = _walk_to_jsonable(value)
    digest = _snapshot_digest(data)
    if digest != _STATE_META.get("sha256"):
        _STATE_META = {
            **_STATE_META,
            "schema": 2,
            "lineage": _STATE_META.get("lineage") or secrets.token_hex(16),
            "revision": int(_STATE_META.get("revision", 0)) + 1,
            "sha256": digest,
            "captured_at": datetime.now(timezone.utc).isoformat(),
        }
    meaningful = _meaningful_digest(data)
    tracker = _backup_tracking()
    tracker["dirty"] = meaningful != tracker.get("last_success_meaningful_sha256")
    _STATE_META["meaningful_sha256"] = meaningful
    data["_state_meta"] = copy.deepcopy(_STATE_META)
    return data


def _stage_persist_snapshot(data: Dict[str, Any], *, verify_metadata=False):
    """Validate and normalize a legacy snapshot before changing any live bucket.

    Missing buckets retain their defaults/current values. Counts are never
    rebuilt from voter lists or per-chat totals; unknown fields survive.
    """
    if not isinstance(data, dict) or not any(k in data for k in _PERSIST_BUCKETS):
        raise ValueError("Snapshot has no recognized state buckets")

    metadata = _snapshot_metadata(data, verify=verify_metadata)

    def int_keys(value):
        result = {}
        for key, item in value.items():
            normalized = int(str(key).strip())
            if normalized in result and result[normalized] != item:
                raise ValueError("Conflicting numeric keys in state")
            result[normalized] = item
        return result

    def pairs(value):
        return list(dict.fromkeys((int(a), int(b)) for a, b in value))

    staged = {}
    for bucket in _PERSIST_BUCKETS:
        if bucket not in data:
            continue
        value = _walk_from_jsonable(copy.deepcopy(data[bucket]))
        if not isinstance(value, dict):
            raise ValueError(f"State bucket {bucket} must be a dictionary")
        if bucket in _TUPLEKEY_BUCKETS:
            unpacked = _unpack_tuple_keys(value)
            if len(unpacked) != len(value):
                raise ValueError(f"Invalid or colliding tuple keys in {bucket}")
            value = unpacked
        elif bucket not in ("global_settings", "active_rebroadcasts", "start_tokens"):
            value = int_keys(value)
        if bucket in ("campaign_messages", "campaign_prompt_msgs"):
            value = {key: pairs(items) for key, items in value.items()}
        if bucket == "campaign_access":
            for record in value.values():
                record["owner_id"] = int(record["owner_id"])
                record["manager_ids"] = list(
                    dict.fromkeys(int(uid) for uid in record.get("manager_ids", []))
                )
        if bucket == "known_chats_admins":
            value = {key: int_keys(items) for key, items in value.items()}
        if bucket == "reaction_prompt_messages":
            value = {
                key: list(dict.fromkeys(int(mid) for mid in mids))
                for key, mids in value.items()
            }
        if bucket in ("campaign_base_msg", "message_to_campaign"):
            value = {key: int(item) for key, item in value.items()}
        if bucket in ("campaign_counters", "reactions_counters"):
            for rec in value.values():
                if not isinstance(rec, dict) or not isinstance(rec.get("voters"), dict):
                    raise ValueError("Invalid vote record; refusing to reset votes")
                for action in ("like", "dislike"):
                    count = rec.get(action)
                    if (
                        not isinstance(count, int)
                        or isinstance(count, bool)
                        or count < 0
                    ):
                        raise ValueError("Invalid stored vote count")
                if rec.get("poll") is not None:
                    poll_options.validate(rec["poll"])
                for action in poll_options.KEYS:
                    if action in rec and (
                        type(rec[action]) is not int or rec[action] < 0
                    ):
                        raise ValueError("Invalid additional poll count")
                rec["voters"] = _normalized_voters(rec.get("voters", {}))
                if "voter_versions" in rec:
                    rec["voter_versions"] = int_keys(rec["voter_versions"])
                    if any(
                        type(version) is not int or version < 1
                        for version in rec["voter_versions"].values()
                    ):
                        raise ValueError("Invalid selection revision")
        if bucket == "sessions":
            restored = {}
            for uid, fields in value.items():
                if not isinstance(fields, dict):
                    raise ValueError("Invalid saved session")
                sess = Session()
                for key, item in fields.items():
                    setattr(sess, key, item)
                if sess.poll is not None:
                    poll_options.validate(sess.poll)
                if sess.poll_ui is not None:
                    ui = sess.poll_ui
                    stages = {"reaction", "styles", "count", "format", "options", "field", "input", "preview_options", "results", "preview"}
                    if not isinstance(ui, dict) or ui.get("stage") not in stages:
                        raise ValueError("Invalid saved poll editor state")
                    if type(ui.get("revision")) is not int or ui["revision"] < 0:
                        raise ValueError("Invalid saved poll editor revision")
                    options = ui.get("options", [])
                    if not isinstance(options, list) or len(options) > poll_options.MAX_OPTIONS:
                        raise ValueError("Invalid saved poll editor options")
                    for option in options:
                        if (
                            not isinstance(option, dict)
                            or set(option) != {"emoji", "text"}
                            or not isinstance(option["emoji"], str)
                            or not isinstance(option["text"], str)
                            or len(option["emoji"]) > 16
                            or len(option["text"]) > 48
                        ):
                            raise ValueError("Invalid saved poll editor option")
                    if ui.get("count") is not None and (
                        type(ui.get("count")) is not int or not 2 <= ui["count"] <= poll_options.MAX_OPTIONS
                    ):
                        raise ValueError("Invalid saved poll editor count")
                    if ui.get("display_mode") not in (None, "emoji", "text", "both"):
                        raise ValueError("Invalid saved poll editor display mode")
                    if ui.get("poll") is not None:
                        poll_options.validate(ui["poll"])
                    if ui.get("prior_poll") is not None:
                        poll_options.validate(ui["prior_poll"])
                    if "prior_use_reactions" in ui and type(ui["prior_use_reactions"]) is not bool:
                        raise ValueError("Invalid saved poll editor reaction state")
                sess.chosen_chats = {int(cid) for cid in sess.chosen_chats}
                sess.allowed_chats = {int(cid) for cid in sess.allowed_chats}
                if sess.campaign_id is not None:
                    sess.campaign_id = int(sess.campaign_id)
                restored[uid] = sess
            value = restored
        if bucket in ("admin_settings", "group_permissions"):
            for rec in value.values():
                for key in ("disabled_chats", "whitelist", "blocked_admins"):
                    if key in rec:
                        rec[key] = {int(uid) for uid in rec[key]}
        if bucket in ("temp_grants", "start_tokens"):
            for rec in value.values():
                exp = rec.get("expires")
                if isinstance(exp, str):
                    exp = datetime.fromisoformat(exp.replace("Z", "+00:00"))
                if isinstance(exp, datetime):
                    exp = _as_utc(exp)
                if exp is not None:
                    rec["expires"] = exp
        if bucket == "active_rebroadcasts":
            for rec in value.values():
                if not isinstance(rec, dict) or not isinstance(
                    rec.get("payload"), dict
                ):
                    raise ValueError("Invalid saved schedule")
                payload = rec["payload"]
                for key in ("owner_id", "campaign_id", "total", "left"):
                    if payload.get(key) is not None:
                        payload[key] = int(payload[key])
                payload["chosen_chats"] = [
                    int(cid) for cid in payload.get("chosen_chats", [])
                ]
                rec["interval"] = int(rec["interval"])
                if rec["interval"] <= 0 or payload.get("left", 0) < 0:
                    raise ValueError("Invalid saved schedule interval/count")
        staged[bucket] = value

    # Check associations before committing; never silently move a message.
    bases = staged.get("campaign_base_msg", campaign_base_msg)
    associations = staged.get("message_to_campaign", message_to_campaign)
    for (camp_id, cid), mid in bases.items():
        if (cid, mid) in associations and associations[(cid, mid)] != camp_id:
            raise ValueError("Conflicting original campaign association")
    for bucket in (
        "campaign_messages",
        "campaign_base_msg",
        "message_to_campaign",
        "campaign_prompt_msgs",
    ):
        if bucket not in staged:
            staged[bucket] = copy.deepcopy(globals()[bucket])
    _repair_campaign_associations(
        staged["campaign_messages"],
        staged["campaign_base_msg"],
        staged["message_to_campaign"],
        staged["campaign_prompt_msgs"],
    )
    extras = {
        key: copy.deepcopy(value)
        for key, value in data.items()
        if key not in _PERSIST_BUCKETS and key != "_state_meta"
    }
    return staged, extras, metadata


def apply_persist_snapshot(data: Dict[str, Any], *, verify_metadata=False) -> None:
    global _STATE_WRITES_ALLOWED, _PERSIST_EXTRAS, _STATE_META
    staged, extras, metadata = _stage_persist_snapshot(
        data, verify_metadata=verify_metadata
    )
    protection_module = globals().get("protection")
    if protection_module is not None:
        protection_module.armed.clear()
        protection_module.generation += 1
        if "group_protection" not in staged.get("global_settings", {}):
            old_protection = global_settings.get("group_protection")
            if isinstance(old_protection, dict):
                old_protection["enabled"] = False
    _ADMIN_PANEL_SESSIONS.clear()
    _ADMIN_ACCESS_PENDING.clear()
    for bucket, value in staged.items():
        if bucket != "global_settings":
            globals()[bucket].clear()
        globals()[bucket].update(value)
    # Older snapshots have no display preference; keep the compatibility
    # default traditional without touching vote identities or option labels.
    global_settings.setdefault("poll_display_enhanced", False)
    global_settings.setdefault("poll_option_text_limit", 25)
    _PERSIST_EXTRAS = extras
    _STATE_META = metadata
    if not metadata:
        missing = [bucket for bucket in _PERSIST_BUCKETS if bucket not in data]
        if missing:
            _STATE_META["legacy_missing_buckets"] = missing
            logger.warning(
                "Legacy backup lacks state buckets: %s; existing/default values retained",
                ", ".join(missing),
            )
    _STATE_WRITES_ALLOWED = True


def _poll_statistics(record, definition):
    config = poll_options.configuration(definition, ("👍", "👎"))
    return " | ".join(poll_options.labels(record, config))


_POLL_TOTAL_FOOTER = re.compile(r"(?:\r?\n){0,2}\u2063\u0625\u062c\u0645\u0627\u0644\u064a \u0627\u0644\u0645\u0634\u0627\u0631\u0643\u064a\u0646: \d+\u2063$")


def _poll_display_enhanced():
    return global_settings.get("poll_display_enhanced", False) is True


def _poll_display_keyboard():
    selected = _poll_display_enhanced()
    traditional = ("\u2705 " if not selected else "") + "\u0627\u0644\u0639\u0631\u0636 \u0627\u0644\u062a\u0642\u0644\u064a\u062f\u064a"
    enhanced = ("\u2705 " if selected else "") + "\u0627\u0644\u0639\u0631\u0636 \u0627\u0644\u0645\u062d\u0633\u0651\u0646"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(traditional, callback_data="panel:poll_display:traditional")],
        [InlineKeyboardButton(enhanced, callback_data="panel:poll_display:enhanced")],
    ])


def _poll_option_limit_keyboard():
    selected = _poll_option_text_limit()
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                ("✅ " if value == selected else "") + f"{value} حرفًا",
                callback_data=f"panel:poll_option_limit:{value}",
            )
            for value in (20, 25)
        ],
        [
            InlineKeyboardButton(
                ("✅ " if value == selected else "") + f"{value} حرفًا",
                callback_data=f"panel:poll_option_limit:{value}",
            )
            for value in (35, 48)
        ],
    ])


async def _render_poll_display_panel(query):
    selected = (
        "\u0627\u0644\u0645\u062d\u0633\u0651\u0646"
        if _poll_display_enhanced()
        else "\u0627\u0644\u062a\u0642\u0644\u064a\u062f\u064a"
    )
    on = global_settings.get("reactions_feature_enabled", True)
    toggle_label = (
        "\u23f9\ufe0f \u0625\u064a\u0642\u0627\u0641"
        if on
        else "\u25b6\ufe0f \u062a\u0634\u063a\u064a\u0644"
    )
    status_label = (
        "\u0645\u0641\u0639\u0651\u0644\u0629"
        if on
        else "\u0645\u0639\u0637\u0651\u0644\u0629"
    )
    rows = [
        [InlineKeyboardButton(
            toggle_label + " \u0627\u0644\u062a\u0641\u0627\u0639\u0644\u0627\u062a",
            callback_data="panel:react_toggle",
        )],
        *_poll_display_keyboard().inline_keyboard,
        *_poll_option_limit_keyboard().inline_keyboard,
        [InlineKeyboardButton("\u2b05\ufe0f \u0631\u062c\u0648\u0639", callback_data="panel:back")],
    ]
    text = (
        "\U0001f44d \u062d\u0627\u0644\u0629 \u0627\u0644\u062a\u0641\u0627\u0639\u0644\u0627\u062a: "
        + f"*{status_label}*\n"
        + "\u0648\u0636\u0639 \u0627\u0644\u0639\u0631\u0636 \u0627\u0644\u0645\u0639\u062a\u0645\u062f: "
        + f"*{selected}*"
        + "\n"
        + "\u0623\u0642\u0635\u0649 \u0637\u0648\u0644 \u0644\u0646\u0635 \u0627\u0644\u062e\u064a\u0627\u0631: "
        + f"*{_poll_option_text_limit()}* \u062d\u0631\u0641\u064b\u0627"
    )
    return await _panel_replace(
        query,
        text,
        reply_markup=InlineKeyboardMarkup(rows),
        parse_mode="Markdown",
    )

def _poll_option_text_limit():
    value = global_settings.get("poll_option_text_limit", 25)
    return value if type(value) is int and value in (20, 25, 35, 48) else 25


def _poll_labels_fit(config):
    sample = {key: 0 for key in poll_options.KEYS}
    return all(
        len(label.encode("utf-16-le")) // 2 <= 64
        for label in poll_options.labels(sample, config)
    )


def _restore_telegram_objects(class_name, values):
    if not values:
        return []
    module = sys.modules.get("telegram")
    cls = getattr(module, class_name, None) if module else None
    if cls is None:
        return values
    return [cls.de_json(value, None) if isinstance(value, dict) else value for value in values]


def _poll_total_edit(message, record):
    """Return a reversible text/caption edit; preserve the publisher body verbatim."""
    source_data = message if isinstance(message, dict) else None
    current_text = (
        source_data.get("text") if source_data else getattr(message, "text", None)
    )
    current_caption = (
        source_data.get("caption") if source_data else getattr(message, "caption", None)
    )
    if source_data:
        kind = source_data.get("kind")
        current = current_text if kind == "text" else (current_caption or "")
        limit = 4096 if kind == "text" else 1024
        entities = source_data.get("entities")
    elif current_text is not None:
        kind, current, limit = "text", current_text, 4096
        entities = getattr(message, "entities", None)
    else:
        has_media = any(
            getattr(message, field, None)
            for field in ("photo", "video", "animation", "document", "audio")
        )
        if current_caption is None and not has_media:
            return None
        kind, current, limit = "caption", current_caption or "", 1024
        entities = getattr(message, "caption_entities", None)
    base = _POLL_TOTAL_FOOTER.sub("", current)
    if _poll_display_enhanced():
        config = poll_options.configuration(record, ("👍", "👎"))
        total = sum(poll_options.counts(record, config))
        footer = f"\n\n\u2063\u0625\u062c\u0645\u0627\u0644\u064a \u0627\u0644\u0645\u0634\u0627\u0631\u0643\u064a\u0646: {total}\u2063"
        def telegram_length(value):
            return len(value.encode("utf-16-le")) // 2

        if telegram_length(base) + telegram_length(footer) <= limit:
            base += footer
    if base == current and not (source_data and not _poll_display_enhanced()):
        return None
    if source_data:
        entities = _restore_telegram_objects("MessageEntity", entities)
        preview = source_data.get("link_preview_options")
        if preview:
            preview = _restore_telegram_objects("LinkPreviewOptions", [preview])[0]
        show_caption_above_media = source_data.get("show_caption_above_media")
    else:
        preview = getattr(message, "link_preview_options", None)
        show_caption_above_media = getattr(message, "show_caption_above_media", None)
    return {
        "kind": kind,
        "text": base,
        "entities": entities,
        "link_preview_options": preview,
        "show_caption_above_media": show_caption_above_media,
    }


def _campaign_poll_source(message):
    """Make a JSON-safe, reversible source snapshot for a published poll post."""
    text = getattr(message, "text", None)
    if text is not None:
        kind, value, entities = "text", text, getattr(message, "entities", None)
    else:
        caption = getattr(message, "caption", None)
        has_media = any(
            getattr(message, field, None)
            for field in ("photo", "video", "animation", "document", "audio")
        )
        if caption is None and not has_media:
            return None
        kind, value = "caption", caption or ""
        entities = getattr(message, "caption_entities", None)
    value = _POLL_TOTAL_FOOTER.sub("", value)
    preview = getattr(message, "link_preview_options", None)
    return {
        "kind": kind,
        "text": value if kind == "text" else None,
        "caption": value if kind == "caption" else None,
        "entities": [item.to_dict() for item in (entities or [])],
        "link_preview_options": preview.to_dict() if preview else None,
        "show_caption_above_media": getattr(
            message, "show_caption_above_media", None
        ),
    }


def _store_campaign_poll_source(record, chat_id, message_id, message):
    source = _campaign_poll_source(message)
    if not source:
        return False
    encoded = json.dumps(source, sort_keys=True, ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(encoded).hexdigest()
    record.setdefault("poll_display_sources", {}).setdefault(digest, source)
    record.setdefault("poll_display_posts", {})[f"{chat_id}:{message_id}"] = digest
    return True


def _get_campaign_poll_source(record, chat_id, message_id):
    digest = record.get("poll_display_posts", {}).get(f"{chat_id}:{message_id}")
    return record.get("poll_display_sources", {}).get(digest) if digest else None


def _share_campaign_source_with_base_copies(record, campaign_id, source_chat, source_mid):
    digest = record.get("poll_display_posts", {}).get(
        f"{source_chat}:{source_mid}"
    )
    if not digest or digest not in record.get("poll_display_sources", {}):
        return False
    posts = record.setdefault("poll_display_posts", {})
    changed = False
    for (known_campaign, chat_id), message_id in campaign_base_msg.items():
        key = f"{chat_id}:{message_id}"
        if known_campaign == campaign_id and key not in posts:
            posts[key] = digest
            changed = True
    return changed


def _voting_keyboard(chat_id, message_id, campaign_id=None, attach=True):
    if campaign_id is None:
        rec = reactions_counters.get((chat_id, message_id))
        style = reaction_style_by_message.get((chat_id, message_id), "thumbs")
        allowed = global_settings.get("reactions_feature_enabled", True)
    else:
        rec = campaign_counters.get(campaign_id)
        style = campaign_styles.get(campaign_id, "thumbs")
        allowed = _campaign_reactions_allowed(campaign_id)
    if rec is None or not attach or not allowed:
        return None
    config = poll_options.configuration(rec, _get_reaction_pair(style))
    buttons = [
        InlineKeyboardButton(label, callback_data=f"{action}:{chat_id}:{message_id}")
        for label, action in zip(
            poll_options.labels(rec, config, enhanced=_poll_display_enhanced()),
            poll_options.KEYS,
        )
    ]
    # Text labels need the full row. Emoji-only three-option polls fit evenly
    # on one row; two/four-option polls remain balanced two-column grids.
    width = 1 if any(option["text"] for option in config["options"]) else (
        3 if len(buttons) == 3 else 2
    )
    rows = [buttons[i : i + width] for i in range(0, len(buttons), width)]
    # Telegram clients render button rows in visual left-to-right order even
    # in Arabic chats. Reverse each row only so the negative choice is nearest
    # the bot avatar on the left while every button keeps its original action.
    return InlineKeyboardMarkup([list(reversed(row)) for row in rows])


async def _edit_voting_keyboard(
    bot, chat_id, message_id, markup_factory, *, content_factory=None
):
    global _KEYBOARD_NEXT_AT
    pair = (chat_id, message_id)
    if pair in _UNAVAILABLE_KEYBOARDS:
        return True
    if _KEYBOARD_DEFERRED.get(pair, {}).get("until", 0) > _KEYBOARD_NOW():
        return False
    async with _KEYBOARD_EDIT_LOCK:
        for attempt in range(_KEYBOARD_RETRY_LIMIT + 1):
            await _KEYBOARD_SLEEP(
                max(
                    0,
                    _KEYBOARD_NEXT_AT - _KEYBOARD_NOW(),
                    _KEYBOARD_CHAT_NEXT_AT.get(chat_id, 0) - _KEYBOARD_NOW(),
                )
            )
            kb = (
                markup_factory()
            )  # Latest counts and policy after every rate-limit wait.
            signature = (
                tuple(
                    tuple((b.text, b.callback_data) for b in row)
                    for row in kb.inline_keyboard
                )
                if kb
                else None
            )
            content_edit = content_factory() if content_factory else None
            content_signature = (
                (content_edit["kind"], content_edit["text"])
                if content_edit else None
            )
            content_unchanged = (
                content_factory is None
                or _POLL_DISPLAY_CONFIRMED.get(pair) == content_signature
            )
            if (
                pair in _KEYBOARD_CONFIRMED
                and _KEYBOARD_CONFIRMED[pair] == signature
                and content_unchanged
            ):
                return True
            try:
                if content_edit:
                    if content_edit["kind"] == "text":
                        await bot.edit_message_text(
                            chat_id=chat_id,
                            message_id=message_id,
                            text=content_edit["text"],
                            entities=content_edit.get("entities"),
                            link_preview_options=content_edit.get(
                                "link_preview_options"
                            ),
                            reply_markup=kb,
                        )
                    else:
                        await bot.edit_message_caption(
                            chat_id=chat_id,
                            message_id=message_id,
                            caption=content_edit["text"],
                            caption_entities=content_edit.get("entities"),
                            show_caption_above_media=content_edit.get(
                                "show_caption_above_media"
                            ),
                            reply_markup=kb,
                        )
                else:
                    await bot.edit_message_reply_markup(
                        chat_id=chat_id, message_id=message_id, reply_markup=kb
                    )
            except BadRequest as exc:
                error = str(exc).lower()
                if (
                    "message to edit not found" in error
                    or "chat not found" in error
                ):
                    _UNAVAILABLE_KEYBOARDS.add(pair)
                    _KEYBOARD_DEFERRED.pop(pair, None)
                    return True
                if "message is not modified" not in error:
                    failure = _KEYBOARD_DEFERRED.get(pair, {}).get("attempts", 0) + 1
                    _KEYBOARD_DEFERRED[pair] = {
                        "attempts": failure,
                        "until": _KEYBOARD_NOW()
                        + min(60 * 2 ** min(failure - 1, 6), 3600),
                    }
                    logger.warning(
                        "keyboard_edit_deferred chat=%s mid=%s error=%s",
                        chat_id,
                        message_id,
                        "chat_not_found"
                        if "chat not found" in str(exc).lower()
                        else "edit_rejected",
                    )
                    return False
            except RetryAfter as exc:
                delay = (
                    exc.retry_after.total_seconds()
                    if hasattr(exc.retry_after, "total_seconds")
                    else float(exc.retry_after)
                )
                _KEYBOARD_NEXT_AT = _KEYBOARD_NOW() + max(
                    delay, _KEYBOARD_EDIT_INTERVAL
                )
                if attempt == _KEYBOARD_RETRY_LIMIT:
                    raise
                continue
            except NetworkError:
                _KEYBOARD_NEXT_AT = _KEYBOARD_NOW() + min(2**attempt, 8)
                if attempt == _KEYBOARD_RETRY_LIMIT:
                    return False
                continue
            except TelegramError:
                return False
            _KEYBOARD_NEXT_AT = _KEYBOARD_NOW() + _KEYBOARD_EDIT_INTERVAL
            _KEYBOARD_CHAT_NEXT_AT[chat_id] = _KEYBOARD_NOW() + _KEYBOARD_CHAT_INTERVAL
            _KEYBOARD_CONFIRMED[pair] = signature
            if content_factory is not None:
                _POLL_DISPLAY_CONFIRMED[pair] = content_signature
            _KEYBOARD_DEFERRED.pop(pair, None)
            return True
    return False


async def _drain_keyboard_queue(context):
    active = {rec["payload"].get("campaign_id") for rec in active_rebroadcasts.values()}
    campaigns = sorted(_DIRTY_CAMPAIGNS, key=lambda camp: (camp not in active, camp))
    for camp in campaigns:
        if (
            camp in campaign_counters
            and _CAMPAIGN_KEYBOARD_RETRY_AT.get(camp, 0) <= _KEYBOARD_NOW()
            and not _CAMPAIGN_SYNC_LOCKS.get(camp, asyncio.Lock()).locked()
        ):
            await _sync_campaign_keyboards(context, camp)
            return
    for cid, mid in list(_DIRTY_SINGLE_MESSAGES):
        if (cid, mid) not in reactions_counters or _KEYBOARD_DEFERRED.get(
            (cid, mid), {}
        ).get("until", 0) > _KEYBOARD_NOW():
            continue
        await _sync_single_keyboard(context, cid, mid)
        return


async def _resync_all_keyboards(bot):
    from types import SimpleNamespace

    if _KEYBOARD_RESYNC_LOCK.locked():
        return
    async with _KEYBOARD_RESYNC_LOCK:
        ctx = SimpleNamespace(application=application, bot=bot)
        campaigns = (
            set(campaign_messages) | set(campaign_prompt_msgs) | set(campaign_counters)
        )
        campaigns.update(camp for camp, _ in campaign_base_msg)
        _DIRTY_CAMPAIGNS.update(campaigns)
        _DIRTY_SINGLE_MESSAGES.update(
            key for key in reactions_counters if key not in message_to_campaign
        )
        active = {
            rec["payload"].get("campaign_id") for rec in active_rebroadcasts.values()
        }
        if _KEYBOARD_PRIORITY_CAMPAIGN in campaigns:
            active.add(_KEYBOARD_PRIORITY_CAMPAIGN)
        if not campaigns & active and campaigns:
            active.add(max(campaigns))
        # Active messages first; history is drained gradually by the existing autosave.
        for camp in sorted(campaigns & active):
            await _sync_campaign_keyboards(ctx, camp)
        for cid, mid in list(_DIRTY_SINGLE_MESSAGES)[:1]:
            await _sync_single_keyboard(ctx, cid, mid)


async def _sync_single_keyboard(context, chat_id, message_id, display_message=None):
    key = (chat_id, message_id)
    _DIRTY_SINGLE_MESSAGES.add(key)
    if key not in reactions_counters:
        logger.warning(
            "keyboard_held_missing_aggregate chat=%s mid=%s", chat_id, message_id
        )
        return
    lock = _SINGLE_SYNC_LOCKS.setdefault(key, asyncio.Lock())
    if lock.locked():
        return
    async with lock:
        targets = {message_id: True}
        targets.update({mid: False for mid in reaction_prompt_messages.get(key, [])})
        before = copy.deepcopy(reactions_counters.get(key))
        for mid, attach in targets.items():
            try:
                ok = await _edit_voting_keyboard(
                    context.bot,
                    chat_id,
                    mid,
                    lambda attach=attach: _voting_keyboard(
                        chat_id, message_id, attach=attach
                    ),
                    content_factory=(
                        lambda: _poll_total_edit(
                            display_message, reactions_counters[key]
                        )
                        if display_message is not None and mid == message_id
                        else None
                    ),
                )
            except TelegramError:
                ok = False
            if not ok:
                return
        if before == reactions_counters.get(key):
            _DIRTY_SINGLE_MESSAGES.discard(key)


def load_state():
    """Read only: startup awaits any Telegram recovery before accepting work."""
    global _STATE_WRITES_ALLOWED, _HAS_TRUSTED_STATE
    _HAS_TRUSTED_STATE = False
    globals().pop("_NEED_TG_RESTORE", None)
    try:
        with open(STATE_PATH, "r", encoding="utf-8") as stream:
            raw = json.load(stream)
        apply_persist_snapshot(raw, verify_metadata=True)
        _HAS_TRUSTED_STATE = True
        logger.info("State loaded from %s", STATE_PATH)
        return True
    except FileNotFoundError:
        reason = "missing"
    except Exception:
        logger.exception("State recovery failed; source file will not be overwritten")
        reason = "invalid"
    _STATE_WRITES_ALLOWED = False
    globals()["_NEED_TG_RESTORE"] = reason
    return False


async def autosave_loop():
    while True:
        await asyncio.sleep(10)
        save_state()
        await _drain_keyboard_queue(application)


# =============================
# Global singletons / state
# =============================
global_settings = {
    "scheduling_enabled": True,
    "schedule_locked": False,
    "rebroadcast_interval_seconds": 7200,  # 2h
    "rebroadcast_total": 4,
    "pin_feature_enabled": True,
    "reactions_feature_enabled": True,
    "maintenance_mode": False,
    "default_reactions_enabled": True,
    "poll_display_enhanced": False,
    "poll_option_text_limit": 25,
    "hide_links_default": False,
    "reaction_prompt_text": "✍️ شَارِكْنَا رَأْيَكَ عَبْرَ التَّفَاعُل أَدْنَاهُ 👇",  # ✅ الجديد
}
admin_settings: Dict[int, Dict[str, Any]] = {}
group_permissions: Dict[int, Dict[str, Any]] = {}
known_chats: Dict[int, Dict[str, Any]] = {}
known_chats_admins: Dict[int, Dict[int, str]] = {}
sessions: Dict[int, "Session"] = {}
temp_grants: Dict[int, Dict[str, Any]] = {}
reactions_counters: Dict[Tuple[int, int], Dict[str, Any]] = {}
campaign_messages: Dict[int, List[Tuple[int, int]]] = {}
campaign_base_msg: Dict[Tuple[int, int], int] = {}
message_to_campaign: Dict[Tuple[int, int], int] = {}
campaign_prompt_msgs: Dict[int, List[Tuple[int, int]]] = {}
campaign_counters: Dict[int, Dict[str, Any]] = {}
active_rebroadcasts: Dict[str, Dict[str, Any]] = {}  # name -> {interval, payload}
panel_state: Dict[int, str] = {}
start_tokens: Dict[str, Dict[str, Any]] = {}

# campaign id generator
_campaign_seq = 0


def new_campaign_id() -> int:
    """Avoid same-millisecond and restored campaign identity collisions."""
    global _campaign_seq
    used = set(campaign_messages) | set(campaign_counters) | set(campaign_styles)
    used.update(camp_id for camp_id, _ in campaign_base_msg)
    _campaign_seq = max(
        int(time.time() * 1000), _campaign_seq + 1, max(used, default=0) + 1
    )
    return _campaign_seq


# =============================
# Text clean & link helpers
# =============================
START_TOKEN_RE = re.compile(r"/start\s+\S+", re.IGNORECASE)
IDSHAT_RE = re.compile(r"idshat\S*", re.IGNORECASE)
URL_RE = re.compile(r"(https?://[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+)")


def sanitize_text(text: Optional[str]) -> Optional[str]:
    if not text:
        return text
    txt = START_TOKEN_RE.sub("", text)
    txt = IDSHAT_RE.sub("", txt)
    txt = re.sub(r"\n{3,}", "\n\n", txt)
    txt = re.sub(r"[ \t]{2,}", " ", txt)
    return txt.strip()


def make_html_with_hidden_links(text: str) -> str:
    parts: List[str] = []
    last = 0
    idx = 1
    for m in URL_RE.finditer(text):
        start, end = m.span()
        url = m.group(1)
        if start > last:
            parts.append(html.escape(text[last:start]))
        label = "اضغط هنا" if idx == 1 else f"اضغط هنا ({idx})"
        idx += 1
        parts.append(f'<a href="{html.escape(url, quote=True)}">{label}</a>')
        last = end
    parts.append(html.escape(text[last:]))
    return "".join(parts)


def hidden_links_or_plain(text: Optional[str], hide: bool) -> Optional[str]:
    if not text:
        return text
    text = sanitize_text(text)
    return make_html_with_hidden_links(text) if hide else text


# =============================
# Session
# =============================
@dataclass
class Session:
    stage: str = "waiting_first_input"  # waiting_first_input | collecting | ready_options | choosing_chats
    entry_idle: bool = False  # /start menu alone is not an active content prompt.
    text: Optional[str] = None
    media_list: List[Tuple[str, str, Optional[str]]] = field(
        default_factory=list
    )  # (type, file_id, caption)
    single_attachment: Optional[Tuple[str, str, Optional[str]]] = None
    use_reactions: bool = True
    pin_enabled: bool = True
    chosen_chats: Set[int] = field(default_factory=set)
    picker_msg_id: Optional[int] = None
    picker_page: int = 0
    panel_msg_id: Optional[int] = None
    preview_action_msg_id: Optional[int] = None
    schedule_active: bool = False
    rebroadcast_interval_seconds: int = 7200
    rebroadcast_total: int = 0
    campaign_id: Optional[int] = None
    allowed_chats: Set[int] = field(default_factory=set)
    is_temp_granted: bool = False
    granted_by: Optional[int] = None
    poll: Optional[Dict[str, Any]] = None
    poll_edit_pending: bool = False
    poll_ui: Optional[Dict[str, Any]] = None


# =============================
# Settings & helper getters
# =============================
def _commit_mapping_changes(mapping, **changes):
    previous = {key: copy.deepcopy(mapping[key]) for key in changes if key in mapping}
    missing = set(changes) - set(mapping)
    mapping.update(changes)
    if save_state(sync=True):
        return True
    for key in changes:
        if key in missing:
            mapping.pop(key, None)
        else:
            mapping[key] = previous[key]
    return False


def get_settings(user_id: int) -> Dict[str, Any]:
    s = admin_settings.setdefault(
        user_id,
        {
            "disabled_chats": set(),
            "templates": [],
            "reaction_prompt_text": "✍️ *شَارِكْنَا رَأْيَكَ عَبْرَ التَّفَاعُل أَدْنَاهُ* 👇",
            "permissions_mode": "all",  # or whitelist
            "whitelist": set(),
            "default_reactions_enabled": global_settings.get(
                "default_reactions_enabled", True
            ),
            "hide_links_default": global_settings.get("hide_links_default", False),
        },
    )
    return s


def _publishing_restriction(user_id, sess=None, chat_id=None):
    """One current policy for intake, old callbacks and queued delivery."""
    s = get_settings(user_id)
    if global_settings.get("maintenance_mode", False):
        return "🛠️ النشر متوقف للصيانة."
    is_global_admin = _is_bot_owner(user_id)
    if not _feature_allowed(user_id, "publishing_enabled") or (not is_global_admin and (
        s.get("permissions_mode") == "whitelist"
        and user_id not in s.get("whitelist", set())
    )):
        return "🔒 صلاحية النشر متوقفة لهذا المستخدم."
    if (
        not is_global_admin
        and sess is not None
        and sess.is_temp_granted
        and not _user_has_active_grant(user_id)
    ):
        return "🔒 التصريح المؤقت منتهي أو مستخدم."
    targets = (
        {chat_id} if chat_id is not None else set(getattr(sess, "chosen_chats", set()))
    )
    if not is_global_admin and targets and all(
        cid in s.get("disabled_chats", set())
        or user_id in group_permissions.get(cid, {}).get("blocked_admins", set())
        for cid in targets
    ):
        return "🔒 النشر غير مسموح في الوجهات المحددة."
    return None


_PUBLISHING_FEATURES = {
    "publish": ("publishing_enabled", "النشر"),
    "tools": ("tools_enabled", "أدوات إعداد المنشور"),
    "schedule": ("scheduling_enabled", "الجدولة وإعادة النشر"),
    "pin": ("pin_feature_enabled", "تثبيت المنشور"),
    "react": ("reactions_feature_enabled", "التفاعلات والاستطلاعات"),
    "binary": ("binary_reactions_enabled", "التفاعل الثنائي ورموزه"),
    "poll": ("custom_polls_enabled", "الاستطلاع المخصص وخياراته"),
    "dest": ("choose_chats_enabled", "اختيار وجهات النشر"),
    "preview": ("preview_enabled", "معاينة المنشور"),
    "edit": ("edit_content_enabled", "تعديل محتوى المسودة"),
    "clear": ("clear_draft_enabled", "مسح المسودة"),
}
_PUBLISHING_ROLES = {"owner": "المالك", "assistant": "المساعد المفوض", "admin": "المشرف", "member": "العضو المصرح له"}


def _publishing_role(uid):
    if _is_bot_owner(uid):
        return "owner"
    if _admin_delegates().get(str(uid), {}).get("active") is True:
        return "assistant"
    if any(uid in admins or str(uid) in admins for admins in known_chats_admins.values()):
        return "admin"
    return "member"


def _feature_value(user_id, feature, field):
    profile = get_settings(user_id)
    defaults = global_settings.get("publishing_feature_roles", {}).get(feature, {}).get(_publishing_role(user_id), {})
    individual = profile.get(feature) if field == "enabled" else profile.get("publishing_feature_visibility", {}).get(feature)
    return individual if type(individual) is bool else defaults.get(field, True) is True


def _feature_allowed(user_id, feature):
    if not global_settings.get(feature, True) or not _feature_value(user_id, feature, "enabled"):
        return False
    return feature not in ("binary_reactions_enabled", "custom_polls_enabled") or _feature_allowed(user_id, "reactions_feature_enabled")


def _feature_visible(user_id, feature):
    return _feature_value(user_id, feature, "visible") and (
        feature in ("publishing_enabled", "tools_enabled")
        or _feature_value(user_id, "tools_enabled", "visible")
    )


def _feature_denial(user_id, feature):
    if not global_settings.get(feature, True):
        return "🔒 الخدمة مقفلة مركزياً للجميع."
    if feature in ("binary_reactions_enabled", "custom_polls_enabled") and not _feature_allowed(user_id, "reactions_feature_enabled"):
        return _feature_denial(user_id, "reactions_feature_enabled")
    return "🔒 استخدام الخدمة غير متاح لهذا الحساب وفق صلاحياته الحالية."


def _publishing_button_feature(data):
    if data == "done": return "tools_enabled"
    if data == "publish": return "publishing_enabled"
    if data == "preview": return "preview_enabled"
    if data == "back_to_collect": return "edit_content_enabled"
    if data == "clear": return "clear_draft_enabled"
    if data == "toggle_pin": return "pin_feature_enabled"
    if data.startswith(("ssched", "schedule_menu")): return "scheduling_enabled"
    if data.startswith(("choose_chats", "chats_page:", "toggle_chat:")) or data in ("select_all", "done_chats"):
        return "choose_chats_enabled"
    if data.startswith("reactions_set:") or data == "toggle_reactions": return "binary_reactions_enabled"
    if data == "reactions_menu": return "reactions_feature_enabled"
    if data.startswith("pollui:"):
        action = data.split(":", 2)[-1]
        if action == "type:binary" or action == "styles" or action.startswith("style:"): return "binary_reactions_enabled"
        if action == "type:custom": return "custom_polls_enabled"
    return None


def _publishing_keyboard(markup, uid):
    if uid is None: return markup
    rows = []
    for row in markup.inline_keyboard:
        buttons = []
        for button in row:
            feature = _publishing_button_feature(button.callback_data or "")
            if feature and not _feature_visible(uid, feature) and button.callback_data != "done": continue
            if feature and not _feature_allowed(uid, feature):
                button = InlineKeyboardButton("🔒 " + button.text.lstrip("🔒 "), callback_data=button.callback_data)
            buttons.append(button)
        if buttons: rows.append(buttons)
    return InlineKeyboardMarkup(rows)


async def _refresh_publishing_keyboards(bot, user_ids=None):
    """Refresh known draft/preview/picker messages; callbacks remain authoritative."""
    from types import SimpleNamespace

    for uid, sess in list(sessions.items()):
        if user_ids is not None and uid not in user_ids:
            continue
        s = get_settings(uid)
        restricted = _publishing_restriction(uid, sess) or (
            not _feature_allowed(uid, "tools_enabled")
        )
        cancel = InlineKeyboardMarkup(
            [[InlineKeyboardButton("❌ إنهاء", callback_data="cancel")]]
        )
        for message_field in ("panel_msg_id", "preview_action_msg_id", "picker_msg_id"):
            mid = getattr(sess, message_field, None)
            if not mid:
                continue
            if restricted:
                kb = cancel
            elif message_field == "preview_action_msg_id":
                kb = InlineKeyboardMarkup(
                    [
                        [InlineKeyboardButton("🚀 نشر الآن", callback_data="publish")],
                        [InlineKeyboardButton("❌ إنهاء", callback_data="cancel")],
                    ]
                )
            elif message_field == "picker_msg_id":
                candidates = (
                    set(sess.allowed_chats)
                    if sess.is_temp_granted
                    else await list_authorized_chats(SimpleNamespace(bot=bot), uid)
                )
                active = [
                    cid
                    for cid in candidates
                    if cid not in s.get("disabled_chats", set())
                    and uid
                    not in group_permissions.get(cid, {}).get("blocked_admins", set())
                ]
                kb = build_chats_keyboard(active, sess.chosen_chats, s, getattr(sess, "picker_page", 0))
            else:
                kb = (
                    keyboard_collecting(uid)
                    if sess.stage in ("waiting_first_input", "collecting")
                    else keyboard_ready_options(sess, s, uid)
                )
            try:
                await bot.edit_message_reply_markup(
                    chat_id=uid, message_id=mid, reply_markup=kb
                )
            except TelegramError:
                logger.warning("Draft keyboard refresh deferred for %s", uid)


async def _commit_admin_change(context, message, mapping, *, actor_id=None, remove_fields=(), **changes):
    if actor_id is not None and not await _can_use_admin_panel(context.bot, actor_id):
        await message.reply_text(_ADMIN_DENIED)
        return False
    removed = {key: copy.deepcopy(mapping[key]) for key in remove_fields if key in mapping}
    for key in remove_fields:
        mapping.pop(key, None)
    if not _commit_mapping_changes(mapping, **changes):
        mapping.update(removed)
        await message.reply_text("\u26a0\ufe0f \u062a\u0639\u0630\u0651\u0631 \u062d\u0641\u0638 \u0627\u0644\u062a\u063a\u064a\u064a\u0631. \u0628\u0642\u064a \u0627\u0644\u0625\u0639\u062f\u0627\u062f \u0627\u0644\u0633\u0627\u0628\u0642 \u0641\u0639\u0627\u0644\u064b\u0627.")
        return False
    if set(changes) == {"admin_access_delegates"}:
        if not await _confirm_remote_state(context.bot):
            await message.reply_text(
                "تعذر تأكيد حفظ التفويض في Telegram؛ لا يُعلن نجاح العملية."
            )
            return False
        return True
    _restore_rebroadcasts(context.application)
    affected = {
        uid for uid, profile in admin_settings.items() if profile is mapping
    } or None
    await _refresh_publishing_keyboards(context.bot, affected)
    if "reactions_feature_enabled" in changes:
        if mapping is global_settings:
            await _resync_all_keyboards(context.bot)
        else:
            for campaign in list(campaign_counters):
                if _campaign_publisher(campaign) in (affected or set()):
                    await _sync_campaign_keyboards(context, campaign)
    if not await _confirm_remote_state(context.bot):
        await message.reply_text(
            "\u26a0\ufe0f \u0627\u0644\u062a\u063a\u064a\u064a\u0631 \u0641\u0639\u0627\u0644 \u0645\u062d\u0644\u064a\u0627\u064b\u060c \u0644\u0643\u0646 \u062d\u0641\u0638\u0647 \u0641\u064a \u0645\u062c\u0645\u0648\u0639\u0629 \u0627\u0644\u0646\u0633\u062e \u0644\u0645 \u064a\u062a\u0623\u0643\u062f. \u0644\u0627 \u062a\u0641\u062a\u0631\u0636 \u062b\u0628\u0627\u062a\u0647 \u0628\u0639\u062f \u0625\u0639\u0627\u062f\u0629 \u0627\u0644\u062a\u0634\u063a\u064a\u0644."
        )
        return False
    return True


async def _publishing_permissions_panel(query, context, data):
    """Administrative views over the existing global/account settings only."""
    parts = data.split(":")
    actor = query.from_user.id
    action = parts[2] if len(parts) > 2 else "home"
    code = parts[3] if len(parts) > 3 else None
    back = [("◀️ رجوع", "panel:pub:home"), ("🏠 الرئيسية", "panel:back")]
    def markup(rows):
        return InlineKeyboardMarkup([[InlineKeyboardButton(label, callback_data=route) for label, route in row] for row in rows])
    if action == "home":
        rows = [[(title, f"panel:pub:f:{key}")] for key, (_, title) in _PUBLISHING_FEATURES.items()]
        rows += [[("إعدادات الإعادة الحالية", "panel:schedule")], [("عرض الاستطلاعات وحدود الخيارات", "panel:reactions")],
                 [("صلاحيات الحسابات والوجهات", "panel:permissions")], [("◀️ رجوع", "panel:publishing"), ("🏠 الرئيسية", "panel:back")]]
        await _panel_replace(query, "صلاحيات ومميزات النشر\nاختر الميزة لإدارة استخدامها وظهورها والاستثناءات الفردية.\nالقفل المركزي يسبق أي تصريح؛ إظهار الزر لا يمنح استخدامه.", reply_markup=markup(rows))
        return
    if code not in _PUBLISHING_FEATURES:
        return
    feature, title = _PUBLISHING_FEATURES[code]
    if action == "g":
        if not await _commit_admin_change(context, query.message, global_settings, actor_id=actor,
                                          **{feature: not global_settings.get(feature, True)}): return
        action = "f"
    if action == "r":
        if len(parts) != 6 or parts[4] not in _PUBLISHING_ROLES or parts[5] not in ("enabled", "visible"): return
        policy = copy.deepcopy(global_settings.get("publishing_feature_roles", {}))
        record = policy.setdefault(feature, {}).setdefault(parts[4], {})
        record[parts[5]] = not record.get(parts[5], True)
        if not await _commit_admin_change(context, query.message, global_settings, actor_id=actor, publishing_feature_roles=policy): return
        action = "f"
    if action == "find":
        context.user_data["permission_search_pending"] = True
        context.user_data["publishing_feature_search"] = code
        await _panel_replace(query, "أرسل معرّف Telegram موجباً للحساب أو اسمه المعروف. اختيار الحساب لا يمنحه حق النشر في أي مجموعة.",
            reply_markup=markup([[("◀️ رجوع", f"panel:pub:f:{code}"), ("🏠 الرئيسية", "panel:back")]]))
        return
    if action == "xp":
        caption, keyboard = _permissions_search_page(context.user_data.get("permission_search_query", ""), int(parts[4]), query.from_user, feature_code=code)
        await _panel_replace(query, caption, reply_markup=keyboard)
        return
    if action in ("u", "ue", "uv"):
        if len(parts) != 5 or not parts[4].isascii() or not parts[4].isdigit() or not 0 < int(parts[4]) < 2**63: return
        uid = int(parts[4]); profile = get_settings(uid)
        if action in ("ue", "uv"):
            visibility = copy.deepcopy(profile.get("publishing_feature_visibility", {}))
            current = profile.get(feature) if action == "ue" else visibility.get(feature)
            value = True if current is None else False if current is True else None
            if action == "ue":
                kwargs = {feature: value} if value is not None else {}
                if not await _commit_admin_change(context, query.message, profile, actor_id=actor,
                    remove_fields=(feature,) if value is None else (), **kwargs): return
            else:
                if value is None: visibility.pop(feature, None)
                else: visibility[feature] = value
                if not await _commit_admin_change(context, query.message, profile, actor_id=actor, publishing_feature_visibility=visibility): return
        def state(value): return "وراثة الفئة" if value is None else "مسموح" if value is True else "ممنوع"
        label = _permissions_user_label(uid, _permissions_user_names(query.from_user))
        text = (f"{title}\nالحساب: {label}\nالفئة المعروفة: {_PUBLISHING_ROLES[_publishing_role(uid)]}\n"
                f"القفل المركزي: {'مفتوح' if global_settings.get(feature, True) else 'مقفل'}\n"
                f"استثناء الاستخدام: {state(profile.get(feature))}\n"
                f"استثناء الظهور: {state(profile.get('publishing_feature_visibility', {}).get(feature))}\n"
                f"الإتاحة الفعلية: {'مسموح' if _feature_allowed(uid, feature) else 'ممنوع'}\n"
                "اضغط للتبديل: وراثة ← سماح ← منع. السماح لا يتجاوز قفل الخدمة أو صلاحيات الوجهة.")
        await _panel_replace(query, text, reply_markup=markup([
            [("تغيير استثناء الاستخدام", f"panel:pub:ue:{code}:{uid}")],
            [("تغيير استثناء الظهور", f"panel:pub:uv:{code}:{uid}")],
            [("◀️ رجوع للاستثناءات", f"panel:pub:x:{code}:0"), ("🏠 الرئيسية", "panel:back")]]))
        return
    if action == "x":
        users = sorted(uid for uid, profile in admin_settings.items()
                       if feature in profile or feature in profile.get("publishing_feature_visibility", {}))
        page = min(max(0, int(parts[4])), max(0, (len(users)-1)//8))
        rows = [[(_permissions_user_label(uid, _permissions_user_names(query.from_user)), f"panel:pub:u:{code}:{uid}")]
                for uid in users[page*8:page*8+8]]
        if page: rows.append([("السابق", f"panel:pub:x:{code}:{page-1}")])
        if (page+1)*8 < len(users): rows.append([("التالي", f"panel:pub:x:{code}:{page+1}")])
        rows += [[("إضافة حساب أو البحث عنه", f"panel:pub:find:{code}")],
                 [("◀️ رجوع للميزة", f"panel:pub:f:{code}"), ("🏠 الرئيسية", "panel:back")]]
        await _panel_replace(query, f"{title} — استثناءات الحسابات\n{len(users)} حساب؛ الصفحة {page+1}", reply_markup=markup(rows))
        return
    if action == "f":
        policy = global_settings.get("publishing_feature_roles", {}).get(feature, {})
        rows = [[("قفل مركزي: " + ("مفتوح" if global_settings.get(feature, True) else "مقفل"), f"panel:pub:g:{code}")]]
        for role, label in _PUBLISHING_ROLES.items():
            value = policy.get(role, {})
            rows.append([(label, "noop"),
                ("استخدام: " + ("✅" if value.get("enabled", True) else "⛔"), f"panel:pub:r:{code}:{role}:enabled"),
                ("ظهور: " + ("✅" if value.get("visible", True) else "⛔"), f"panel:pub:r:{code}:{role}:visible")])
        rows += [[("الاستثناءات الفردية للحسابات", f"panel:pub:x:{code}:0")], back]
        extra = "\nالتفاعلات والاستطلاعات يجب أن تكون مفتوحة أيضاً." if code in ("binary", "poll") else ""
        await _panel_replace(query, title + "\nهذه افتراضات الفئات؛ استثناء الحساب يسبقها، والقفل المركزي يسبق الجميع."
            "\nتظل حقوق الوجهة والتصريح المؤقت مطلوبة. الرجوع والإنهاء وإيقاف الإعادة متاحة لصاحب صلاحيتها دائماً." + extra, reply_markup=markup(rows))
def _campaign_publisher(campaign_id):
    owner = campaign_access.get(campaign_id, {}).get("owner_id")
    if owner is None:
        owner = next(
            (
                r["payload"].get("owner_id")
                for r in active_rebroadcasts.values()
                if r["payload"].get("campaign_id") == campaign_id
            ),
            None,
        )
    return owner


def _campaign_reactions_allowed(campaign_id):
    if campaign_access.get(campaign_id, {}).get("reactions_enabled") is False:
        return False
    if any(
        rec["payload"].get("campaign_id") == campaign_id
        and rec["payload"].get("use_reactions") is False
        for rec in active_rebroadcasts.values()
    ):
        return False
    owner = _campaign_publisher(campaign_id)
    return global_settings.get("reactions_feature_enabled", True) and (
        owner is None or _feature_allowed(owner, "reactions_feature_enabled")
    )


def _user_controls_keyboard(uid):
    settings = admin_settings.get(uid, {})
    fields = {
        "publishing_enabled": "النشر",
        "tools_enabled": "أدوات النشر",
        "reactions_feature_enabled": "التفاعلات",
        "pin_feature_enabled": "التثبيت",
        "scheduling_enabled": "الجدولة",
    }
    rows = [
        [
            InlineKeyboardButton(
                f"{'✅' if _feature_allowed(uid, key) else '⛔'} {label}",
                callback_data=f"perm:user_toggle:{uid}:{key}",
            )
        ]
        for key, label in fields.items()
    ]
    rows.append([InlineKeyboardButton("⬅️ رجوع", callback_data="panel:permissions")])
    return InlineKeyboardMarkup(rows)


async def is_admin_in_chat(
    context: ContextTypes.DEFAULT_TYPE, chat_id: int, user_id: int
) -> bool:
    try:
        member = await context.bot.get_chat_member(chat_id, user_id)
        return member.status in ("administrator", "creator")
    except Exception:
        return False


async def chats_where_user_is_admin(
    context: ContextTypes.DEFAULT_TYPE, user_id: int
) -> List[int]:
    return await list_authorized_chats(context, user_id)


def add_log(user_id: int, text: str) -> None:
    s = get_settings(user_id)
    logs = s.setdefault("logs", [])
    logs.append({"ts": datetime.now(timezone.utc).isoformat(), "text": text})
    save_state()


# =============================
# Keyboards
# =============================
def keyboard_collecting(user_id=None) -> InlineKeyboardMarkup:
    if user_id is not None and (
        _publishing_restriction(user_id, sessions.get(user_id))
        or (
            not _feature_allowed(user_id, "tools_enabled")
        )
    ):
        return InlineKeyboardMarkup(
            [[InlineKeyboardButton("❌ إنهاء", callback_data="cancel")]]
        )
    return _publishing_keyboard(InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ تم", callback_data="done")],
        [InlineKeyboardButton("❌ إنهاء", callback_data="cancel")],
    ]), user_id)


def build_chats_keyboard(
    chat_ids: List[int], chosen: Set[int], settings: Dict[str, Any], page: int = 0
) -> InlineKeyboardMarkup:
    chat_ids = sorted(set(chat_ids))
    page_size = 10
    page_count = max(1, (len(chat_ids) + page_size - 1) // page_size)
    page = min(max(0, int(page)), page_count - 1)
    rows: List[List[InlineKeyboardButton]] = []
    for cid in chat_ids[page * page_size : (page + 1) * page_size]:
        ch = known_chats.get(cid, {"title": str(cid), "type": "group"})
        title = ch.get("title") or str(cid)
        typ = ch.get("type") or "group"
        badge = "\U0001f4e2" if typ == "channel" else "\U0001f465"
        mark = "\u2705" if cid in chosen else "\u25ab\ufe0f"
        rows.append([InlineKeyboardButton(f"{badge} {mark} {title}", callback_data=f"toggle_chat:{cid}")])
    if page_count > 1:
        navigation = []
        if page > 0:
            navigation.append(InlineKeyboardButton("\u2b05\ufe0f \u0627\u0644\u0633\u0627\u0628\u0642", callback_data=f"chats_page:{page - 1}"))
        navigation.append(InlineKeyboardButton(f"{page + 1}/{page_count}", callback_data="noop"))
        if page + 1 < page_count:
            navigation.append(InlineKeyboardButton("\u0627\u0644\u062a\u0627\u0644\u064a \u27a1\ufe0f", callback_data=f"chats_page:{page + 1}"))
        rows.append(navigation)
    rows.append([
        InlineKeyboardButton("\u2705 \u062a\u062d\u062f\u064a\u062f \u0627\u0644\u0643\u0644", callback_data="select_all"),
        InlineKeyboardButton(f"\u062a\u0645 \u0627\u062e\u062a\u064a\u0627\u0631 ({len(chosen)})", callback_data="done_chats"),
    ])
    rows.append([InlineKeyboardButton("\u21a9\ufe0f \u0627\u0644\u0631\u062c\u0648\u0639", callback_data="back_main")])
    return InlineKeyboardMarkup(rows)

def _fmt_interval(secs: int) -> str:
    if secs < 60:
        return f"{secs}ث"
    if secs < 3600:
        m = secs // 60
        return f"{m}د"
    h = secs // 3600
    return f"{h}س"


def build_session_schedule_keyboard(sess: "Session", user_id=None) -> InlineKeyboardMarkup:
    if not global_settings.get("scheduling_enabled", True):
        return InlineKeyboardMarkup(
            [[InlineKeyboardButton("⬅️ رجوع", callback_data="back_main")]]
        )
    """
    كيبورد إعداد الإعادة: خيارات واضحة، إبراز الخيار الحالي، حالة مختصرة.
    - يُخفي صف "الدقائق" دون حذفه (يمكن تفعيله لاحقًا لأغراض الاختبار).
    """
    # الحالة الحالية
    cur_int = int(getattr(sess, "rebroadcast_interval_seconds", 0) or 0)
    cur_total = int(getattr(sess, "rebroadcast_total", 0) or 0)
    is_on = bool(getattr(sess, "schedule_active", False))

    def _sel(label: str, selected: bool) -> str:
        return f"✅ {label}" if selected else label

    rows: List[List[InlineKeyboardButton]] = []

    # ===== (اختياري) صف الدقائق — مُعطّل افتراضيًا ولا يُعرض =====
    SHOW_MINUTE_BUTTONS = False
    if SHOW_MINUTE_BUTTONS:
        minute_opts = [(60, "🧪 1د"), (120, "2د"), (300, "5د")]
        rows.append(
            [
                InlineKeyboardButton(
                    _sel(lbl, cur_int == sec), callback_data=f"ssched_int:{sec}"
                )
                for sec, lbl in minute_opts
            ]
        )

    # ===== صف الساعات =====
    hour_opts = [(7200, "2س"), (14400, "4س"), (21600, "6س"), (43200, "12س")]
    rows.append(
        [
            InlineKeyboardButton(
                _sel(lbl, cur_int == sec), callback_data=f"ssched_int:{sec}"
            )
            for sec, lbl in hour_opts
        ]
    )

    # ===== عدد مرات الإعادة =====
    count_opts = [2, 4, 8, 12]
    rows.append(
        [
            InlineKeyboardButton(
                _sel(f"{n}×", cur_total == n), callback_data=f"ssched_count:{n}"
            )
            for n in count_opts
        ]
    )

    # ===== حفظ / متابعة =====
    rows.append(
        [
            InlineKeyboardButton("💾 حفظ الإعداد", callback_data="sschedule_done"),
            InlineKeyboardButton("▶️ متابعة", callback_data="back_main"),
        ]
    )

    # ===== شريط الحالة (واضح ومختصر) =====
    try:
        if cur_int > 0:
            try:
                # استخدم دالتك إن وُجدت
                interval_txt = _fmt_interval(cur_int)
            except Exception:
                # بديل بسيط
                h = (cur_int + 3599) // 3600
                m = (cur_int % 3600) // 60
                interval_txt = f"{h}س" + (f" {m}د" if m else "")
        else:
            interval_txt = "—"

        status = f"الفاصل: {interval_txt} • المرات: {cur_total}× • الحالة: {'مفعّل' if is_on else 'غير مفعّل'}"
    except Exception:
        status = "—"

    rows.append([InlineKeyboardButton(f"ℹ️ {status}", callback_data="noop")])

    return _publishing_keyboard(InlineKeyboardMarkup(rows), user_id)


def _get_reaction_pair(style: str) -> Tuple[str, str]:
    return {
        "thumbs": ("\U0001f44d", "\U0001f44e"),
        "faces": ("\U0001f642", "\U0001f641"),
        "hearts": ("\u2764\ufe0f", "\U0001f494"),
    }.get(style, ("\U0001f44d", "\U0001f44e"))

def _get_sess_style(
    sess: "Session", s_for_user: Optional[Dict[str, Any]] = None
) -> str:
    # نقرأ من الجلسة إن وُجد، وإلا من آخر اختيار محفوظ بالمشرف، وإلا thumbs
    style = getattr(sess, "reactions_style", None)
    if style:
        return style
    if s_for_user and s_for_user.get("last_reactions_style"):
        return s_for_user["last_reactions_style"]
    return "thumbs"


def keyboard_ready_options(
    sess: "Session", settings: Dict[str, Any], user_id=None
) -> InlineKeyboardMarkup:
    """
    كيبورد خيارات المنشور (مرحلة ready_options):
    - يحترم التعطيل المركزي من لوحة المسؤول:
      reactions_feature_enabled / scheduling_enabled / pin_feature_enabled
    - يعرض نمط التفاعلات الحالي (pos/neg) عند التفعيل
    """
    gs = global_settings
    btns: List[List[InlineKeyboardButton]] = []
    if (
        (user_id is not None and not _feature_allowed(user_id, "tools_enabled"))
        or gs.get("maintenance_mode", False)
        or (user_id is not None and _publishing_restriction(user_id, sess))
    ):
        return InlineKeyboardMarkup(
            [[InlineKeyboardButton("❌ إنهاء", callback_data="cancel")]]
        )

    # 🎭 التفاعلات — تُعرض فقط إذا مفعّلة مركزيًا + مفعّلة للمشرف + مفعّلة داخل الجلسة
    reactions_allowed = (
        user_id is None or _feature_allowed(user_id, "reactions_feature_enabled")
    )
    if not reactions_allowed:
        btns.append([InlineKeyboardButton("🔒 التفاعلات", callback_data="reactions_menu")])
    else:
        poll_config = getattr(sess, "poll", None)
        if poll_config:
            options = poll_config.get("options", [])
            count = len(options)
            if count == 2:
                chosen_pair = " ".join(option.get("emoji", "") for option in options).strip()
                label = f"\u0627\u0644\u062a\u0641\u0627\u0639\u0644\u0627\u062a {chosen_pair}".strip()
            else:
                label = f"\u0627\u0644\u062a\u0641\u0627\u0639\u0644\u0627\u062a ({count})"
        else:
            cur_style = getattr(sess, "reactions_style", None) or settings.get("last_reactions_style", "thumbs")
            pos, neg = _get_reaction_pair(cur_style)
            label = f"\u0627\u0644\u062a\u0641\u0627\u0639\u0644\u0627\u062a {pos} {neg}" if sess.use_reactions else "\u274c \u0627\u0644\u062a\u0641\u0627\u0639\u0644\u0627\u062a"
        btns.append([InlineKeyboardButton(label, callback_data="reactions_menu")])

    # 🗂️ اختيار الوجهات (يُخفى عند التصريح المؤقت المقيَّد بوجهة واحدة)
    if not (
        getattr(sess, "is_temp_granted", False)
        and getattr(sess, "allowed_chats", set())
    ):
        btns.append(
            [
                InlineKeyboardButton(
                    "🗂️ اختيار الوجهات (مجموعات/قنوات)", callback_data="choose_chats"
                )
            ]
        )

    # ⏱️ الجدولة — تُعرض فقط إذا مفعّلة مركزيًا
    if user_id is None or _feature_visible(user_id, "scheduling_enabled"):
        if gs.get("schedule_locked", False):
            hrs = max(1, int(gs.get("rebroadcast_interval_seconds", 3600))) // 3600
            total = int(gs.get("rebroadcast_total", 0) or 0)
            btns.append(
                [
                    InlineKeyboardButton(
                        f"⏱️ الإعادة (مقفلة): كل {hrs} ساعة × {total}",
                        callback_data="noop",
                    )
                ]
            )
        else:
            hrs = (
                max(
                    1,
                    int(
                        getattr(
                            sess,
                            "rebroadcast_interval_seconds",
                            gs.get("rebroadcast_interval_seconds", 3600),
                        )
                    ),
                )
                // 3600
            )
            total = int(
                getattr(sess, "rebroadcast_total", gs.get("rebroadcast_total", 0)) or 0
            )
            label = (
                "⏱️ تفعيل الجدولة"
                if not getattr(sess, "schedule_active", False)
                else f"⏱️ الإعادة: كل {hrs} ساعة × {total}"
            )
            btns.append([InlineKeyboardButton(label, callback_data="schedule_menu")])

    # 📌 التثبيت — يُعرض فقط إذا مفعّل مركزيًا
    if user_id is None or _feature_visible(user_id, "pin_feature_enabled"):
        pin_on = bool(getattr(sess, "pin_enabled", True))
        btns.append(
            [
                InlineKeyboardButton(
                    "📌 تعطيل التثبيت" if pin_on else "📌 تفعيل التثبيت",
                    callback_data="toggle_pin",
                )
            ]
        )

    # 🔙 العودة إلى تحرير المحتوى دون مسحه / إنهاء الجلسة / معاينة
    btns.append(
        [InlineKeyboardButton("⬅️ رجوع لتحرير المحتوى", callback_data="back_to_collect")]
    )
    btns.append([InlineKeyboardButton("❌ إنهاء جلسة النشر", callback_data="cancel")])
    if (str(sess.text or "").strip() or sess.media_list or sess.single_attachment) and sess.chosen_chats:
        btns.append([InlineKeyboardButton("👁️ معاينة", callback_data="preview")])

    return _publishing_keyboard(InlineKeyboardMarkup(btns), user_id)


# =============================
# Panel helpers
# =============================
def _effective_schedule_options(sess, user_id=None):
    locked = global_settings.get("schedule_locked", False)
    interval = int(
        global_settings["rebroadcast_interval_seconds"]
        if locked
        else sess.rebroadcast_interval_seconds
    )
    total = int(
        global_settings["rebroadcast_total"] if locked else sess.rebroadcast_total
    )
    active = (
        bool(global_settings.get("scheduling_enabled", True))
        and (user_id is None or _feature_allowed(user_id, "scheduling_enabled"))
        and (total > 0 if locked else bool(sess.schedule_active))
    )
    return active, interval, total


def status_text(sess: "Session", user_id=None) -> str:
    gs = global_settings
    attach_map = {"document": "مستند", "audio": "ملف صوتي", "voice": "رسالة صوتية"}
    check, cross = "✅", "❌"
    lines = []

    # 📋 العنوان
    lines.append("*📋 ملخص الجلسة*")

    # 📝 المحتوى
    has_text = bool(getattr(sess, "text", None))
    media_list = list(getattr(sess, "media_list", []) or [])
    single_att = getattr(sess, "single_attachment", None)
    att_txt = attach_map.get(single_att[0], single_att[0]) if single_att else cross
    lines.append(
        f"*📝 المحتوى*: نص {check if has_text else cross} • وسائط {len(media_list)} • مرفق {att_txt}"
    )

    # ⚙️ الخيارات (تحترم التعطيل المركزي)
    use_reacts = bool(getattr(sess, "use_reactions", False))
    pin_enabled = bool(getattr(sess, "pin_enabled", True))
    chosen_cnt = len(getattr(sess, "chosen_chats", set()) or [])

    if not gs.get("reactions_feature_enabled", True) or (
        user_id is not None
        and not _feature_allowed(user_id, "reactions_feature_enabled")
    ):
        reacts_part = "تفاعلات معطّلة مركزياً" if not gs.get("reactions_feature_enabled", True) else "تفاعلات غير متاحة للحساب"
    else:
        reacts_part = f"تفاعلات {check if use_reacts else cross}"

    if not gs.get("pin_feature_enabled", True) or (
        user_id is not None and not _feature_allowed(user_id, "pin_feature_enabled")
    ):
        pin_part = "تثبيت معطّل مركزياً" if not gs.get("pin_feature_enabled", True) else "تثبيت غير متاح للحساب"
    else:
        pin_part = f"تثبيت {'📌' if pin_enabled else cross}"

    lines.append(f"*⚙️ الخيارات*: {reacts_part} • {pin_part} • وجهات {chosen_cnt}")

    # ⏱️ الجدولة (تحترم التعطيل/القفل المركزي)
    sched_enabled = gs.get("scheduling_enabled", True) and (
        user_id is None or _feature_allowed(user_id, "scheduling_enabled")
    )
    sched_locked = gs.get("schedule_locked", False)
    schedule_active, effective_interval, effective_total = _effective_schedule_options(
        sess, user_id
    )

    if not sched_enabled:
        sched_line = "*⏱️ الجدولة*: معطّلة مركزيًا"
    else:
        if schedule_active:
            total = effective_total
            secs = effective_interval
            hrs = (secs + 3599) // 3600 if secs > 0 else 0
            sched_line = f"*\u0627\u0644\u062c\u062f\u0648\u0644\u0629*: \u0645\u0641\u0639\u0651\u0644\u0629 \u2022 \u0643\u0644 {hrs} \u0633\u0627\u0639\u0629 \u00d7 {total}"
        else:
            sched_line = "*\u0627\u0644\u062c\u062f\u0648\u0644\u0629*: \u063a\u064a\u0631 \u0645\u0641\u0639\u0651\u0644\u0629"
        if sched_locked:
            sched_line += " \u2022 \u0645\u0642\u0641\u0644\u0629"
    lines.append(sched_line)

    if sess.poll:
        config = poll_options.validate(sess.poll)
        lines.append(
            "التصويت: "
            + " | ".join(
                _md_escape(o["emoji"] + " " + o["text"]) for o in config["options"]
            )
        )
        lines.append("عرض النسب: " + ("نعم" if config["percentages"] else "لا"))
    # 📦 الحملة (بدون شرطة إذا لا يوجد ID)
    campaign_id = getattr(sess, "campaign_id", None)
    if campaign_id is not None:
        lines.append(f"*📦 المنشور*: ID `{campaign_id}` • حفظ تلقائي {check}")
    else:
        lines.append(f"*📦 المنشور*: حفظ تلقائي {check}")

    return "\n".join(lines)


async def push_panel(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    sess: Session,
    header_text: str,
    reply_markup=None,
):
    # احذف لوحة سابقة إن وجدت
    preview_id = getattr(sess, "preview_action_msg_id", None)
    if preview_id and preview_id != getattr(sess, "panel_msg_id", None):
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=preview_id)
        except Exception:
            try:
                await context.bot.edit_message_reply_markup(
                    chat_id=chat_id, message_id=preview_id, reply_markup=None
                )
            except Exception:
                pass
        sess.preview_action_msg_id = None

    old_panel_id = getattr(sess, "panel_msg_id", None)

    # اختيار لوحة الأزرار حسب المرحلة
    kb = reply_markup or (
        keyboard_collecting(chat_id)
        if sess.stage in ("waiting_first_input", "collecting")
        else keyboard_ready_options(sess, get_settings(chat_id), chat_id)
    )

    if not any(b.callback_data == "publish_close" for row in kb.inline_keyboard for b in row):
        kb = InlineKeyboardMarkup([list(row) for row in kb.inline_keyboard] + [[InlineKeyboardButton("❌ إنهاء جلسة النشر", callback_data="publish_close")]])

    # نص منسّق Markdown عادي (بدون \\n)
    text = f"📋 *لوحة المنشور*\n{header_text}\n\n{status_text(sess, chat_id)}"

    # Prefer editing the active publishing panel in place.  This keeps one
    # operational message per user instead of stacking a new menu after every
    # button press.  If Telegram can no longer edit it, fall back to a fresh
    # message and retire the previous keyboard.
    m = None
    if old_panel_id:
        try:
            await context.bot.edit_message_text(
                chat_id=chat_id, message_id=old_panel_id, text=text,
                parse_mode="Markdown", reply_markup=kb,
            )
            sess.panel_msg_id = old_panel_id
            return
        except Exception as exc:
            if "not modified" in str(exc).lower():
                sess.panel_msg_id = old_panel_id
                return
    m = await context.bot.send_message(
        chat_id=chat_id, text=text, parse_mode="Markdown", reply_markup=kb
    )
    sess.panel_msg_id = m.message_id
    if old_panel_id and old_panel_id != m.message_id:
        try:
            await context.bot.edit_message_reply_markup(chat_id=chat_id, message_id=old_panel_id, reply_markup=None)
        except Exception:
            pass


_POLL_UI_LOCKS = {}
_POLL_EMOJI_CHOICES = ("\U0001f44d", "\U0001f44e", "\u2764\ufe0f", "\U0001f602", "\U0001f62e", "\U0001f622", "\U0001f621", "\U0001f525", "\u2705", "\u274c", "\U0001f44f", "\U0001f64f", "\U0001f697", "\u2b50", "\U0001f4af", "\U0001f914")


def _poll_ui_lock(user_id):
    return _POLL_UI_LOCKS.setdefault(int(user_id), asyncio.Lock())


def _poll_ui_markup(sess, user_id=None):
    ui = sess.poll_ui or {}
    stage = ui.get("stage", "reaction")
    rev = int(ui.get("revision", 0))

    def button(label, action):
        return InlineKeyboardButton(label, callback_data=f"pollui:{rev}:{action}")

    rows = []
    if stage == "reaction":
        current_style = _get_sess_style(sess, get_settings(user_id) if user_id is not None else None)
        pair = _get_reaction_pair(current_style)
        rows = [
            [button("\u26a1 \u062a\u0641\u0627\u0639\u0644 \u062b\u0646\u0627\u0626\u064a \u0633\u0631\u064a\u0639", "type:binary")],
            [button("\U0001f4ca \u062a\u0641\u0627\u0639\u0644\u0627\u062a \u0645\u062e\u0635\u0635\u0629", "type:custom")],
            [button("\u274c \u0628\u062f\u0648\u0646 \u062a\u0641\u0627\u0639\u0644\u0627\u062a", "type:none")],
            [button(f"\u0627\u0644\u0631\u0645\u0632\u0627\u0646 \u0627\u0644\u0645\u062e\u062a\u0627\u0631\u0627\u0646: {pair[0]} {pair[1]}", "styles")],
            [button("\u0631\u062c\u0648\u0639", "cancel")],
        ]
    elif stage == "styles":
        pairs = {
            "thumbs": _get_reaction_pair("thumbs"),
            "faces": _get_reaction_pair("faces"),
            "hearts": _get_reaction_pair("hearts"),
        }
        rows = [
            [button(f"{pairs['thumbs'][0]} {pairs['thumbs'][1]}", "style:thumbs")],
            [button(f"{pairs['faces'][0]} {pairs['faces'][1]}", "style:faces")],
            [button(f"{pairs['hearts'][0]} {pairs['hearts'][1]}", "style:hearts")],
            [button("\u0631\u062c\u0648\u0639", "back"), button("\u0625\u0644\u063a\u0627\u0621", "cancel")],
        ]
    elif stage == "count":
        rows = [
            [button(f"{n} خيارات", f"count:{n}") for n in (2, 3, 4)],
            [button(f"{n} خيارات", f"count:{n}") for n in (5, 6)],
        ]
        rows.append([button("رجوع", "back"), button("إلغاء", "cancel")])
    elif stage == "format":
        rows = [
            [button("رموز فقط", "display:emoji")],
            [button("نصوص فقط", "display:text")],
            [button("رموز ونصوص", "display:both")],
            [button("رجوع", "back"), button("إلغاء", "cancel")],
        ]
    elif stage == "options":
        options = ui.get("options", [])
        mode = ui.get("display_mode", "both")
        for i, option in enumerate(options):
            complete = bool(option.get("emoji")) if mode == "emoji" else bool(option.get("text")) if mode == "text" else bool(option.get("emoji") and option.get("text"))
            mark = "✓" if complete else "…"
            value = (option.get("emoji", "") + " " + option.get("text", "")).strip()
            rows.append([button(f"{i + 1}. {mark} {value or 'غير مكتمل'}", f"edit:{i}")])
            controls = []
            if i:
                controls.append(button("⬆️", f"move:{i}:up"))
            if i + 1 < len(options):
                controls.append(button("⬇️", f"move:{i}:down"))
            if len(options) > 2:
                controls.append(button("حذف", f"delete:{i}"))
            if controls:
                rows.append(controls)
        if len(options) < poll_options.MAX_OPTIONS:
            rows.append([button("إضافة خيار", "add")])
        rows.extend([
            [button("معاينة", "preview")],
            [button("متابعة", "next")],
            [button("رجوع", "back"), button("إلغاء", "cancel")],
        ])
    elif stage == "emoji_picker":
        choices = [button(emoji, f"emoji:{index}") for index, emoji in enumerate(_POLL_EMOJI_CHOICES)]
        rows = [choices[i:i + 4] for i in range(0, len(choices), 4)]
        rows.extend([
            [button("\u0625\u062f\u062e\u0627\u0644 \u0631\u0645\u0632 \u0645\u062e\u0635\u0635", "emoji_custom")],
            [button("\u0631\u062c\u0648\u0639 \u0644\u0644\u062e\u064a\u0627\u0631\u0627\u062a", "back_options"), button("\u0625\u0644\u063a\u0627\u0621", "cancel")],
        ])
    elif stage == "field":
        index = int(ui.get("editing", 0))
        mode = ui.get("display_mode", "both")
        fields = []
        if mode in ("emoji", "both"):
            fields.append(button("اختيار الرمز", f"field:{index}:emoji"))
        if mode in ("text", "both"):
            fields.append(button("إدخال النص", f"field:{index}:text"))
        rows = [fields, [button("رجوع للخيارات", "back_options"), button("إلغاء", "cancel")]]
    elif stage == "results":
        rows = [
            [button("عدد الأصوات", "result:counts")],
            [button("النسب المئوية", "result:percentages")],
            [button("العدد والنسبة معاً", "result:both")],
            [button("بدون إحصائيات رقمية", "result:none")],
            [button("رجوع", "back"), button("إلغاء", "cancel")],
        ]
    elif stage == "preview":
        rows = [
            *[[button(label, "preview_noop")] for label in poll_options.labels({key: 0 for key in poll_options.KEYS}, ui.get("poll", {}))],
            [button("✅ اعتماد ومتابعة", "approve")],
            [button("✏️ تعديل الخيارات", "edit_options")],
            [button("تعديل عرض النتائج", "edit_results")],
            [button("رجوع", "back"), button("❌ إلغاء", "cancel")],
        ]
        if not _poll_labels_fit(ui.get("poll", {})):
            rows = [
                row for row in rows
                if all(item.callback_data != "approve" for item in row)
            ]
    elif stage == "preview_options":
        rows = [
            [button("تعديل الخيارات", "back_options")],
            [button("متابعة", "continue_preview")],
            [button("رجوع", "back_options"), button("إلغاء", "cancel")],
        ]
    elif stage == "input":
        rows = [[button("رجوع", "back_options"), button("إلغاء", "cancel")]]
    return _publishing_keyboard(InlineKeyboardMarkup(rows), user_id)


def _poll_ui_status(sess):
    ui = sess.poll_ui or {}
    stage = ui.get("stage", "reaction")
    if stage == "options":
        options = ui.get("options", [])
        mode = ui.get("display_mode", "both")
        complete = [
            bool(o.get("emoji")) if mode == "emoji" else bool(o.get("text")) if mode == "text" else bool(o.get("emoji") and o.get("text"))
            for o in options
        ]
        lines = [f"{i + 1}. {'مكتمل' if done else 'متبقي'} — {(o.get('emoji', '') + ' ' + o.get('text', '')).strip() or '—'}" for i, (o, done) in enumerate(zip(options, complete))]
        return "الخيارات (" + str(sum(complete)) + "/" + str(len(options)) + "):\n" + "\n".join(lines)
    if stage == "emoji_picker":
        return f"اختر رمز الخيار رقم {int(ui.get('editing', 0)) + 1}."
    if stage == "field":
        return f"تعديل الخيار رقم {int(ui.get('editing', 0)) + 1}. اختر الرمز أو أدخل النص."
    if stage == "input":
        field = ui.get("input_field")
        prompt = "أرسل الرمز المطلوب." if field == "emoji" else f"أرسل نص الخيار (حتى {_poll_option_text_limit()} حرفاً)."
        return (ui.get("notice", "") + "\n" if ui.get("notice") else "") + prompt
    if stage == "preview":
        config = ui.get("poll", {})
        labels = poll_options.labels(
            {key: 0 for key in poll_options.KEYS},
            config,
            enhanced=_poll_display_enhanced(),
        )
        if not _poll_labels_fit(config):
            labels.append("\u26a0\ufe0f \u0627\u0644\u0631\u0645\u0632 \u0648\u0646\u0635 \u0627\u0644\u062e\u064a\u0627\u0631 \u064a\u062a\u062c\u0627\u0648\u0632\u0627\u0646 \u062d\u062f \u0637\u0648\u0644 \u0627\u0644\u0632\u0631. \u0642\u0644\u0644 \u0627\u0644\u0646\u0635 \u0642\u0628\u0644 \u0627\u0644\u0627\u0639\u062a\u0645\u0627\u062f.")
        source = sess.text or ""
        if sess.media_list:
            source = (source + "\n" if source else "") + "[وسائط مرفقة]"
        if sess.single_attachment:
            source = (source + "\n" if source else "") + "[ملف مرفق]"
        return "معاينة النشر:\n" + (_md_escape(source) if source else "[بدون نص]") + "\n\n" + "\n".join(labels)
    if stage == "preview_options":
        config = {
            "options": ui.get("options", []),
            "percentages": False,
            "display_mode": ui.get("display_mode", "both"),
        }
        labels = poll_options.labels({key: 0 for key in poll_options.KEYS}, config)
        return "معاينة الخيارات:\n" + "\n".join(labels)
    labels = {
        "reaction": "اختر نوع التفاعل.",
        "styles": "اختر الرموز الافتراضية للتفاعل الثنائي.",
        "count": "اختر عدد الخيارات.",
        "format": "اختر طريقة عرض الخيارات.",
        "results": "اختر طريقة عرض النتائج.",
    }
    return labels.get(stage, "إعداد التفاعلات")


async def _show_poll_ui(context, user_id, sess):
    await push_panel(context, user_id, sess, _poll_ui_status(sess), _poll_ui_markup(sess, user_id))
    save_state(remote=False)


async def _send_poll_preview_content(context, user_id, sess):
    """Show the real draft content privately without publishing or persisting it."""
    hide_links = get_settings(user_id).get("hide_links_default", False)
    caption = sess.text
    parse_mode = "HTML" if hide_links else None
    if sess.single_attachment:
        kind, file_id, attachment_caption = sess.single_attachment
        cap = hidden_links_or_plain(caption or attachment_caption, hide_links)
        method = {
            "document": context.bot.send_document,
            "audio": context.bot.send_audio,
            "voice": context.bot.send_voice,
        }.get(kind)
        if method:
            key = {"document": "document", "audio": "audio", "voice": "voice"}[kind]
            kwargs = {"chat_id": user_id, key: file_id, "caption": cap}
            if kind != "voice":
                kwargs["parse_mode"] = parse_mode
            await method(**kwargs)
        caption = None
    if sess.media_list:
        if len(sess.media_list) > 1:
            media = []
            for index, (kind, file_id, media_caption) in enumerate(sess.media_list):
                text = (caption or media_caption) if index == 0 else media_caption
                text = hidden_links_or_plain(text, hide_links) if text else None
                cls = InputMediaPhoto if kind == "photo" else InputMediaVideo
                media.append(cls(media=file_id, caption=text, parse_mode=parse_mode if text else None))
            await context.bot.send_media_group(chat_id=user_id, media=media)
        else:
            kind, file_id, media_caption = sess.media_list[0]
            text = hidden_links_or_plain(caption or media_caption, hide_links)
            method = context.bot.send_photo if kind == "photo" else context.bot.send_video
            key = "photo" if kind == "photo" else "video"
            await method(chat_id=user_id, **{key: file_id}, caption=text, parse_mode=parse_mode)
    elif caption:
        await context.bot.send_message(
            chat_id=user_id,
            text=hidden_links_or_plain(caption, hide_links),
            parse_mode=parse_mode,
        )


async def _handle_poll_ui_text(update, context, sess):
    uid = int(update.effective_user.id)
    msg = update.effective_message
    async with _poll_ui_lock(uid):
        ui = sess.poll_ui
        if not ui or ui.get("stage") != "input":
            return True
        field = ui.get("input_field")
        index = ui.get("editing")
        value = (msg.text or "").strip()
        if field not in ("emoji", "text") or not isinstance(index, int) or not 0 <= index < len(ui.get("options", [])):
            return False
        if not value or len(value) > (16 if field == "emoji" else _poll_option_text_limit()):
            ui["notice"] = "القيمة غير صالحة؛ أعد إدخال الخيار."
            ui["revision"] = int(ui.get("revision", 0)) + 1
            await _show_poll_ui(context, uid, sess)
            return True
        option = ui["options"][index]
        option[field] = value
        mode = ui.get("display_mode", "both")
        try:
            probe = copy.deepcopy(option)
            if mode == "both":
                probe["emoji"] = probe.get("emoji") or "✓"
                probe["text"] = probe.get("text") or "placeholder"
            elif mode == "emoji":
                probe["text"] = ""
            else:
                probe["emoji"] = "✓"
            poll_options.validate({"options": [probe, {"emoji": "✓", "text": "placeholder"}], "percentages": False})
        except ValueError:
            option[field] = ""
            ui["notice"] = "تعذر قبول هذه القيمة. اختر رمزاً أو نصاً أقصر."
            ui["revision"] = int(ui.get("revision", 0)) + 1
            await _show_poll_ui(context, uid, sess)
            return True
        _poll_ui_advance(ui, index)
        ui["revision"] = int(ui.get("revision", 0)) + 1
        await _show_poll_ui(context, uid, sess)
        save_state()
    return True


def _poll_ui_complete(ui):
    mode = ui.get("display_mode", "both")
    for option in ui.get("options", []):
        if mode == "emoji" and option.get("emoji"):
            continue
        if mode == "text" and option.get("text"):
            continue
        if mode == "both" and option.get("emoji") and option.get("text"):
            continue
        return False
    return len(ui.get("options", [])) == int(ui.get("count", 0))


def _poll_ui_advance(ui, start_index=0):
    """Focus the next missing option field without revisiting saved values."""
    mode = ui.get("display_mode", "both")
    options = ui.get("options", [])
    for offset in range(len(options)):
        index = (int(start_index) + offset) % len(options)
        option = options[index]
        if mode in ("emoji", "both") and not option.get("emoji"):
            ui.update(stage="emoji_picker", editing=index, input_field=None)
            return
        if mode in ("text", "both") and not option.get("text"):
            ui.update(stage="input", editing=index, input_field="text")
            return
    ui.update(stage="options", input_field=None)


async def _handle_poll_ui_callback(query, context, sess, action, revision):
    uid = int(query.from_user.id)
    async with _poll_ui_lock(uid):
        ui = sess.poll_ui
        if not ui or revision != int(ui.get("revision", 0)) or query.message.message_id != sess.panel_msg_id:
            await query.answer("هذه القائمة قديمة. افتح أحدث قائمة.", show_alert=True)
            return
        if action == "preview_noop":
            await query.answer()
            return
        if action == "cancel":
            sess.poll = ui.get("prior_poll")
            sess.use_reactions = ui.get("prior_use_reactions", True)
            sess.poll_ui = None
            sess.poll_edit_pending = False
            await push_panel(context, uid, sess, "تم إلغاء إعداد التفاعلات.")
            save_state()
            return
        if action == "styles" and ui.get("stage") == "reaction":
            ui.update(stage="styles", revision=revision + 1)
        elif action.startswith("style:") and ui.get("stage") == "styles":
            style = action.split(":", 1)[1]
            if style not in ("thumbs", "faces", "hearts"):
                return
            sess.reactions_style = style
            get_settings(uid)["last_reactions_style"] = style
            ui.update(stage="reaction", revision=revision + 1)
            save_state()
        elif action.startswith("type:"):
            kind = action.split(":", 1)[1]
            if kind == "binary":
                sess.poll = None
                sess.use_reactions = True
                get_settings(uid)["default_reactions_enabled"] = True
                sess.poll_ui = None
                await push_panel(context, uid, sess, "تم اختيار التفاعل الثنائي. تابع إعداد النشر.")
                save_state()
                return
            if kind == "none":
                sess.poll = None
                sess.use_reactions = False
                sess.poll_ui = None
                await push_panel(context, uid, sess, "تم اختيار النشر بدون تفاعلات.")
                save_state()
                return
            if kind != "custom":
                return
            ui.update(stage="count", revision=revision + 1)
        elif action.startswith("count:") and ui.get("stage") == "count":
            count = int(action.split(":", 1)[1])
            if count not in (2, 3, 4, 5, 6):
                return
            options = copy.deepcopy(ui.get("options", []))[:count]
            options.extend({"emoji": "", "text": ""} for _ in range(count - len(options)))
            ui.update(count=count, options=options, stage="format", revision=revision + 1)
        elif action.startswith("display:") and ui.get("stage") == "format":
            mode = action.split(":", 1)[1]
            if mode not in ("emoji", "text", "both"):
                return
            ui.update(display_mode=mode, stage="options", revision=revision + 1)
        elif action.startswith("edit:") and ui.get("stage") == "options":
            index = int(action.split(":", 1)[1])
            if index < 0 or index >= len(ui["options"]):
                return
            ui.update(editing=index, stage="field", revision=revision + 1)
        elif action.startswith("field:") and ui.get("stage") == "field":
            _, index, field = action.split(":", 2)
            index = int(index)
            if field not in ("emoji", "text") or index != ui.get("editing"):
                return
            ui.update(stage="emoji_picker" if field == "emoji" else "input", input_field=None if field == "emoji" else field, editing=index, revision=revision + 1)
        elif action == "emoji_custom" and ui.get("stage") == "emoji_picker":
            ui.update(stage="input", input_field="emoji", revision=revision + 1)
        elif action.startswith("emoji:") and ui.get("stage") == "emoji_picker":
            choice_index = int(action.split(":", 1)[1])
            index = int(ui.get("editing", -1))
            if choice_index < 0 or choice_index >= len(_POLL_EMOJI_CHOICES) or index < 0 or index >= len(ui.get("options", [])):
                return
            ui["options"][index]["emoji"] = _POLL_EMOJI_CHOICES[choice_index]
            _poll_ui_advance(ui, index)
            ui["revision"] = revision + 1
        elif action == "back_options" and ui.get("stage") in ("field", "input", "emoji_picker", "preview_options"):
            ui.update(stage="options", input_field=None, revision=revision + 1)
        elif action == "add" and ui.get("stage") == "options" and len(ui["options"]) < poll_options.MAX_OPTIONS:
            ui["options"].append({"emoji": "", "text": ""})
            ui["count"] = len(ui["options"])
            ui.update(revision=revision + 1)
        elif action.startswith("delete:") and ui.get("stage") == "options" and len(ui["options"]) > 2:
            index = int(action.split(":", 1)[1])
            if index < 0 or index >= len(ui["options"]):
                return
            ui["options"].pop(index)
            ui["count"] = len(ui["options"])
            if ui.get("editing") == index:
                ui.pop("editing", None)
            ui.update(revision=revision + 1)
        elif action == "preview" and ui.get("stage") == "options":
            ui.update(stage="preview_options", revision=revision + 1)
        elif action == "continue_preview" and ui.get("stage") == "preview_options":
            if not _poll_ui_complete(ui):
                ui["stage"] = "options"
            else:
                ui["stage"] = "results"
            ui["revision"] = revision + 1
        elif action.startswith("move:") and ui.get("stage") == "options":
            _, raw_index, direction = action.split(":", 2)
            index = int(raw_index)
            target = index - 1 if direction == "up" else index + 1 if direction == "down" else -1
            if index < 0 or index >= len(ui["options"]) or target < 0 or target >= len(ui["options"]):
                return
            ui["options"][index], ui["options"][target] = ui["options"][target], ui["options"][index]
            ui.update(revision=revision + 1)
        elif action == "next" and ui.get("stage") == "options":
            if not _poll_ui_complete(ui):
                await query.answer("أكمل الخيارات المطلوبة أولاً.", show_alert=True)
                return
            ui["stage"] = "results"
            ui["revision"] = revision + 1
        elif action.startswith("result:") and ui.get("stage") == "results":
            mode = action.split(":", 1)[1]
            if mode not in ("counts", "percentages", "both", "none"):
                return
            config = {
                "options": copy.deepcopy(ui["options"]),
                "percentages": mode in ("percentages", "both"),
                "display_mode": ui["display_mode"],
                "result_mode": mode,
            }
            if config["display_mode"] == "text":
                for option in config["options"]:
                    option["emoji"] = option.get("emoji") or "\u2713"
            poll_options.validate(config)
            ui["poll"] = config
            ui["stage"] = "preview"
            ui["revision"] = revision + 1
        elif action == "approve" and ui.get("stage") == "preview":
            poll_options.validate(ui["poll"])
            if not _poll_labels_fit(ui["poll"]):
                await query.answer("\u0642\u0644\u0644 \u0646\u0635 \u0623\u062d\u062f \u0627\u0644\u062e\u064a\u0627\u0631\u0627\u062a \u0642\u0628\u0644 \u0627\u0644\u0627\u0639\u062a\u0645\u0627\u062f \u0644\u0636\u0645\u0627\u0646 \u0638\u0647\u0648\u0631 \u0627\u0644\u0632\u0631 \u0643\u0627\u0645\u0644\u064b\u0627.", show_alert=True)
                return
            sess.poll = copy.deepcopy(ui["poll"])
            sess.use_reactions = True
            get_settings(uid)["default_reactions_enabled"] = True
            sess.poll_ui = None
            sess.poll_edit_pending = False
            await push_panel(context, uid, sess, "تم اعتماد التفاعلات. تابع إلى اختيار المجموعات أو الجدولة أو النشر.")
            save_state()
            return
        elif action == "edit_options" and ui.get("stage") == "preview":
            ui["stage"] = "options"
            ui["revision"] = revision + 1
        elif action == "edit_results" and ui.get("stage") == "preview":
            ui["stage"] = "results"
            ui["revision"] = revision + 1
        elif action == "back":
            back = {"styles": "reaction", "count": "reaction", "format": "count", "options": "format", "preview_options": "options", "results": "options", "preview": "results"}
            next_stage = back.get(ui.get("stage"))
            if not next_stage:
                return
            ui["stage"] = next_stage
            ui["revision"] = revision + 1
        else:
            await query.answer("هذا الإجراء غير متاح في المرحلة الحالية.", show_alert=True)
            return
        if action.startswith("result:") and not ui.get("preview_content_sent"):
            await _send_poll_preview_content(context, uid, sess)
            ui["preview_content_sent"] = True
        await _show_poll_ui(context, uid, sess)
        if action.startswith(("type:", "count:", "display:", "result:", "delete:", "move:")) or action == "add":
            save_state()


async def delete_picker_if_any(
    context: ContextTypes.DEFAULT_TYPE, user_id: int, sess: Session
):
    if sess.picker_msg_id:
        try:
            await context.bot.delete_message(
                chat_id=user_id, message_id=sess.picker_msg_id
            )
        except TelegramError:
            logger.warning("Picker message could not be deleted for %s", user_id)
        sess.picker_msg_id = None


# =============================
# Session start & permissions
# =============================
def _user_has_active_grant(user_id: int) -> bool:
    g = temp_grants.get(user_id)
    if not g or g.get("used"):
        return False
    exp = g.get("expires")
    return (exp is None) or (datetime.now(timezone.utc) <= _as_utc(exp))


def _grant_active_for(user_id: int, chat_id: int) -> bool:
    g = temp_grants.get(user_id)
    if not g or g.get("used"):
        return False
    if g.get("chat_id") != chat_id:
        return False
    exp = g.get("expires")
    return (exp is None) or (datetime.now(timezone.utc) <= _as_utc(exp))


globals()["_grant_active_for"] = _grant_active_for


def _md_escape(s: str) -> str:
    # تفادي كسر Markdown لأسماء فيها رموز خاصة
    return (
        s.replace("\\", "\\\\")
        .replace("_", "\\_")
        .replace("*", "\\*")
        .replace("`", "\\`")
        .replace("[", "\\[")
        .replace("]", "\\]")
    )


async def start_publishing_session(user, context: ContextTypes.DEFAULT_TYPE, *, from_start=False):
    user_id = user.id
    if _release_locked():
        await context.bot.send_message(
            chat_id=user_id, text="⏸️ النشر متوقف مؤقتًا للتحويل الآمن."
        )
        return

    # احترام وضع الصيانة
    if global_settings.get("maintenance_mode", False):
        await context.bot.send_message(
            chat_id=user_id, text="🛠️ نظام النشر تحت الصيانة والتحديث حاليًا."
        )
        return

    s = get_settings(user_id)

    if _publishing_restriction(user_id):
        await context.bot.send_message(
            chat_id=user_id, text=_publishing_restriction(user_id)
        )
        return

    # Keep a live draft when /start is repeated; never erase previously collected content.
    existing = sessions.get(user_id)
    if existing:
        sess = existing
    else:
        sess = Session(
            stage="waiting_first_input",
            entry_idle=True,
            use_reactions=s.get("default_reactions_enabled", True),
            rebroadcast_interval_seconds=global_settings["rebroadcast_interval_seconds"],
            rebroadcast_total=global_settings["rebroadcast_total"],
            schedule_active=False,
        )

        # Existing temporary group grant still limits publication to its approved destination.
        g = temp_grants.get(user_id)
        if (
            g and not g.get("used")
            and (not g.get("expires") or datetime.now(timezone.utc) <= _as_utc(g["expires"]))
        ):
            sess.allowed_chats = {g["chat_id"]}
            sess.is_temp_granted = True
            sess.granted_by = g.get("granted_by")
            sess.chosen_chats = set(sess.allowed_chats)
        sessions[user_id] = sess

    name = html.escape(user.full_name or "مرحباً بك")
    welcome = (
        "✨ <b>أهلاً وسهلاً في مركز OK</b>\n"
        f"<i>👤 {name}</i>\n\n"
        "📢 <b>منظومة النشر الذكي</b>\n"
        "إدارة منشورات المجموعات والقنوات من مكان واحد.\n\n"
        "✦ <b>خدمات النشر</b>\n"
        "📝 إعداد النصوص والمرفقات والألبومات\n"
        "🗂️ اختيار وجهات النشر المصرح بها\n"
        "🗳️ استطلاعات وتفاعلات للأعضاء\n"
        "⏱️ جدولة النشر وإعادة النشر\n"
        "📊 متابعة نتائج النشر والتقارير\n\n"
        "━━━━━━━━━━━━\n"
        "🚀 <b>جلسة النشر جاهزة</b>\n"
        "أرسل النص أو الصورة أو الفيديو أو الملف، ثم اضغط «✅ تم» "
        "لإظهار خيارات المنشور.\n\n"
        "<i>✦ © 2026 جميع الحقوق محفوظة لـ أبَوًّ ثَاَمَرَ  اَلَطَيَبَ ✦</i>"
    )
    welcome = welcome.removesuffix(
        "<i>✦ © 2026 جميع الحقوق محفوظة لـ أبَوًّ ثَاَمَرَ  اَلَطَيَبَ ✦</i>"
    )
    if _user_has_active_grant(user_id):
        welcome += "⚠️ تصريح النشر الممنوح لك صالح للاستخدام مرة واحدة فقط."
    if sess.stage == "publishing" or user_id in _PUBLISHING_USERS:
        keyboard = InlineKeyboardMarkup([])
    elif sess.poll_ui:
        keyboard = _poll_ui_markup(sess, user_id)
    else:
        keyboard = keyboard_ready_options(sess, s, user_id)
    # Entry presentation uses the existing policy; centrally disabled services
    # must not be advertised by the welcome menu.
    rows = []
    for row in keyboard.inline_keyboard:
        buttons = [button for button in row if button.callback_data not in ("done", "cancel") and not (
            (feature := _publishing_button_feature(button.callback_data or ""))
            and not global_settings.get(feature, True)
        )]
        if buttons:
            rows.append(buttons)
    if sess.stage != "publishing" and user_id not in _PUBLISHING_USERS:
        rows.append([InlineKeyboardButton("❌ إنهاء جلسة النشر", callback_data="publish_close")])
    keyboard = InlineKeyboardMarkup(rows)
    sent = await context.bot.send_message(
        chat_id=user_id, text=welcome, parse_mode=ParseMode.HTML,
        reply_markup=keyboard,
    )
    # The callback guard must recognize the menu just sent by /start.
    if sess.stage != "publishing" and user_id not in _PUBLISHING_USERS:
        sess.panel_msg_id = sent.message_id
    save_state()


async def start_publishing_keyword(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != ChatType.PRIVATE:
        return

    user = update.effective_user
    user_id = user.id

    # ⛔ امنع OK أثناء الصيانة (مع صورة)
    if global_settings.get("maintenance_mode", False):
        await send_maintenance_notice(context.bot, user_id)
        return

    if _is_bot_owner(user_id) or _user_has_active_grant(user_id) or await _executive_publish_scope(context.bot, user_id):
        await start_publishing_session(user, context)
        return
    admin_ids = await chats_where_user_is_admin(context, user_id)
    if admin_ids:
        await start_publishing_session(user, context)
        return
    await update.message.reply_text(
        "🔒 هذا الأمر متاح فقط بتصريح مؤقّت فعّال من مشرف المجموعة."
    )


async def cmd_temp_ok(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _release_locked():
        return
    chat = update.effective_chat
    if chat.type not in (ChatType.GROUP, ChatType.SUPERGROUP):
        return

    granter = update.effective_user
    if not _feature_allowed(granter.id, "tools_enabled"):
        await update.message.reply_text("🔒 أدوات النشر متوقفة لهذا المستخدم.")
        return
    if not await is_admin_in_chat(context, chat.id, granter.id):
        try:
            await update.message.reply_text("🚫 هذا الأمر للمشرفين فقط.")
        except Exception:
            pass
        return

    if (
        not update.message.reply_to_message
        or not update.message.reply_to_message.from_user
    ):
        await update.message.reply_text(
            "⚠️ استخدم /ok بالرد على رسالة العضو الذي تريد منحه إذن نشر مؤقّت."
        )
        return

    target = update.message.reply_to_message.from_user
    if target.is_bot:
        await update.message.reply_text("⚠️ لا يمكن منح الصلاحية إلى بوت.")
        return

    # إنشاء التصريح المؤقت
    token = secrets.token_urlsafe(16)
    expires = datetime.now(timezone.utc) + timedelta(minutes=GRANT_TTL_MINUTES)
    start_tokens[token] = {"user_id": target.id, "chat_id": chat.id, "expires": expires}
    temp_grants[target.id] = {
        "chat_id": chat.id,
        "expires": expires,
        "used": False,
        "granted_by": granter.id,
    }

    if not await _confirm_remote_state(context.bot):
        await update.message.reply_text(
            "⚠️ لم يتأكد حفظ التصريح في مجموعة النسخ. لا تستخدمه حتى نجاح الحفظ."
        )
        return

    # رابط البدء العميق
    me = await context.bot.get_me()
    deep_link_tg = f"tg://resolve?domain={me.username}&start={token}"
    kb = InlineKeyboardMarkup(
        [[InlineKeyboardButton("🚀 ابدأ النشر الآن", url=deep_link_tg)]]
    )

    # اسم المستخدم بأسلوب Markdown عادي

    target_name = _md_escape(target.full_name or "")
    md_user_link = f"[{target_name}](tg://user?id={target.id})"
    md_chat_title = _md_escape(chat.title or str(chat.id))

    # رسالة مختصرة في المجموعة (Markdown عادي)
    group_text = (
        f"- 👤 {md_user_link}\n"
        f"**  تفضل أمر نشر مؤقّت**\n"
        f"- ⏳ ينتهي: {ksa_time(expires)}\n"
        f"- ✅ استطلاع تفاعلي ونشر سريع (مؤقّت)\n\n"
        f"اضغط الزر لبدء الجلسة في الخاص."
    )

    # إرسالها كـ رد على رسالة العضو
    try:
        sent = await update.message.reply_to_message.reply_text(
            group_text, parse_mode=ParseMode.MARKDOWN, reply_markup=kb
        )
    except Exception:
        sent = await update.message.reply_text(
            group_text, parse_mode=ParseMode.MARKDOWN, reply_markup=kb
        )

    # ===== إشعار واحد فقط في الخاص =====
    # نستخدم مجموعة عالمية لمنع تكرار إرسال DM لنفس (المستخدم، المجموعة) خلال مدة التصريح.
    _temp_ok_dm_sent = globals().setdefault("_temp_ok_dm_sent", set())

    key = (int(target.id), int(chat.id))
    if key not in _temp_ok_dm_sent:
        try:
            dm_text = (
                f"👋 مرحبًا *{target_name}*\n\n"
                f"   تفضل أمر نشر مؤقّت : *{md_chat_title}*\n"
                f"⏳ ينتهي: {ksa_time(expires)}\n\n"
                f"اضغط الزر لبدء الجلسة."
            )
            await context.bot.send_message(
                chat_id=target.id,
                text=dm_text,
                parse_mode=ParseMode.MARKDOWN,
                reply_markup=kb,
            )
            _temp_ok_dm_sent.add(key)
        except Exception:
            pass

    # حذف رسالة المجموعة تلقائيًا عند انتهاء الوقت
    async def _delete_when_expired(ctx: ContextTypes.DEFAULT_TYPE):
        try:
            await ctx.bot.delete_message(chat_id=chat.id, message_id=sent.message_id)
        except Exception:
            pass

    delay = max(0, int((expires - datetime.now(timezone.utc)).total_seconds()))
    try:
        context.application.job_queue.run_once(_delete_when_expired, when=delay)
    except Exception:
        # في حال عدم توفر JobQueue لأي سبب، نتجاهل الحذف التلقائي بأمان
        pass

    save_state()


async def start_with_token(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == ChatType.PRIVATE and (context.args or []) == ["ok_support"]:
        await support_command(update, context)
        return
    if _release_locked():
        return
    # يُستخدم فقط في الخاص
    if update.effective_chat.type != ChatType.PRIVATE:
        return

    # احترام وضع الصيانة
    if global_settings.get("maintenance_mode", False):
        await update.message.reply_text("🛠️ نظام النشر تحت الصيانة والتحديث حاليًا.")
        return

    user = update.effective_user
    args = context.args or []


    if not args:
        # /start is a publishing welcome, never an admin-panel shortcut.
        # Authorization must be checked before showing publishing controls.
        authorized = _is_bot_owner(user.id) or _user_has_active_grant(user.id)
        if not authorized:
            authorized = bool(await _executive_publish_scope(context.bot, user.id)) or bool(await chats_where_user_is_admin(context, user.id))
        if not authorized:
            delegate = _admin_delegates().get(str(user.id))
            if isinstance(delegate, dict) and delegate.get("active") is True:
                authorized = await _is_current_group_admin(context.bot, user.id)
        if authorized:
            await start_publishing_session(user, context, from_start=True)
            _background_task(protection.console.public_message(update, context), service=True)
            return

        name = html.escape(user.full_name or "مرحباً بك")
        msg = (
            "✨ <b>أهلاً وسهلاً بك في مركز OK</b>\n"
            f"<i>👤 {name}</i>\n\n"
            "📢 <b>خدمات النشر الذكي</b>\n"
            "📝 نشر النصوص والصور والفيديو والمرفقات\n"
            "🗳️ استطلاعات وتفاعلات للأعضاء\n"
            "⏱️ النشر المجدول وإعادة النشر\n"
            "📊 تقارير وإحصائيات النشر\n\n"
            "━━━━━━━━━━━━\n"
            "🔐 <b>كيف تستفيد من الخدمة؟</b>\n"
            "اطلب تصريح نشر مؤقتاً من مشرفي مجموعتك. "
            "بعد منح التصريح، استخدم رابط بدء النشر الذي يصلك من البوت.\n\n"
            "<i>✦ © 2026 جميع الحقوق محفوظة لـ أبَوًّ ثَاَمَرَ  اَلَطَيَبَ ✦</i>"
        )
        await update.message.reply_text(msg, parse_mode=ParseMode.HTML)
        _background_task(protection.console.public_message(update, context), service=True)
        return

    token = args[0]
    rec = start_tokens.get(token)
    if not rec:
        await update.message.reply_text("⛔ رابط غير صالح أو منتهي.")
        return

    if user.id != rec["user_id"]:
        await update.message.reply_text(
            "⛔ هذا الرابط ليس لك. اطلب من المشرفين منحك تصريح نشر مؤقت."
        )
        return

    if datetime.now(timezone.utc) > _as_utc(rec["expires"]):
        await update.message.reply_text("⌛ انتهت صلاحية الرابط.")
        start_tokens.pop(token, None)
        temp_grants.pop(user.id, None)
        save_state()
        return

    await start_publishing_session(user, context, from_start=True)

    start_tokens.pop(token, None)
    save_state()
    _background_task(protection.console.public_message(update, context), service=True)


# =============================
# Input collection
# =============================
def build_next_hint(sess: Session, saved_type: str) -> str:
    has_text = bool(getattr(sess, "text", None) and str(sess.text).strip())
    has_media = bool(getattr(sess, "media_list", []) or [])
    has_attach = bool(getattr(sess, "single_attachment", None))

    can_add = []
    if not has_text:
        can_add.append("📝 نص")
    if not has_media:
        can_add.append("🖼️ صور/فيديو")
    if not has_attach:
        can_add.append("📎 ملف/صوت/فويس")

    return (
        f"*إضافة متاحة*: {' • '.join(can_add)} — ثم اضغط *تم* لبدء اعداد المنشور."
        if can_add
        else "✅ كل شيء جاهز — اضغط *تم* للخيارات."
    )


async def handle_admin_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _release_locked():
        return
    # Security navigation is never publishing input.
    if (getattr(update.effective_message, "text", "") or "").strip().casefold() in ("ox", "/ox"):
        return
    # Explicit active delegation/support sessions retain their existing input contract.
    forwarded = bool(getattr(update.effective_message, "forward_origin", None))
    if await protection.console.input(update, context):
        if forwarded:
            logger.info("ok_forward_route consumed=delegation_session")
        return
    if await _support_input(update, context):
        if forwarded:
            logger.info("ok_forward_route consumed=support_session")
        return
    if await protection.private_input(update, context):
        if forwarded:
            logger.info("ok_forward_route consumed=protection")
        return
    if await _admin_access_input(update, context):
        return
    if await _permissions_search_input(update, context):
        return
    chat = update.effective_chat
    if chat.type != ChatType.PRIVATE:
        return

    user_id = update.effective_user.id
    s = get_settings(user_id)
    sess = sessions.get(user_id)
    msg = update.effective_message  # أكثر أماناً من update.message
    saved_type: Optional[str] = None

    # --- سلوك ok / ok2030x في الخاص (لهما هاندلرات مخصصة) ---
    if msg and msg.text:
        raw = msg.text.strip().lower()
        if raw in ("ok2030x", "ok"):
            # يتم التقاطهما عبر هاندلرات منفصلة، لا نفعل شيئًا هنا
            return
    # --- نهاية السلوك ---

    # 🛠️ احترام وضع الصيانة لأي إدخالات نشر (ليس للوحة التحكم)
    restriction = _publishing_restriction(user_id, sess)
    if restriction:
        await msg.reply_text(restriction)
        return
    if global_settings.get("maintenance_mode", False):
        await send_maintenance_notice(context.bot, user_id)
        return

    # قيود القائمة البيضاء (إن وُجدت)
    if s.get("permissions_mode") == "whitelist" and user_id not in s.get(
        "whitelist", set()
    ):
        try:
            await msg.reply_text("🔒 النشر متاح لأعضاء القائمة البيضاء فقط.")
        except Exception:
            pass
        return

    # التحقق من حالة الجلسة الصالحة لاستقبال المحتوى
    if not sess or sess.stage not in {
        "waiting_first_input",
        "collecting",
        "ready_options",
        "choosing_chats",
    }:
        return

    if not _feature_allowed(user_id, "tools_enabled"):
        await msg.reply_text(_feature_denial(user_id, "tools_enabled"))
        return

    # تجاهل نص فارغ صِرف
    if sess and sess.poll_ui and sess.poll_ui.get("stage") == "input" and msg.text is not None:
        if not _feature_allowed(user_id, "custom_polls_enabled"):
            await msg.reply_text("إعداد التفاعلات متوقف لهذا الحساب.")
            return
        if await _handle_poll_ui_text(update, context, sess):
            return

    if msg.text is not None and not msg.text.strip():
        return

    if sess.poll_edit_pending and not sess.poll_ui:
        sess.poll_edit_pending = False
        sess.poll_ui = {
            "stage": "reaction",
            "revision": 1,
            "prior_poll": copy.deepcopy(sess.poll),
            "prior_use_reactions": bool(sess.use_reactions),
        }
        await _show_poll_ui(context, user_id, sess)
        return

    # --------- استقبال المحتوى ---------
    if sess.stage in ("ready_options", "choosing_chats") and not _feature_allowed(user_id, "edit_content_enabled"):
        await msg.reply_text(_feature_denial(user_id, "edit_content_enabled"))
        return

    # نص منفرد (ليس ضمن ألبوم)
    if msg.text is not None and not getattr(msg, "media_group_id", None):
        clean = sanitize_text(msg.text)
        if clean.strip():
            sess.text = f"{sess.text}\n{clean}" if sess.text else clean
            saved_type = "نص"

    # ألبوم وسائط (صور/فيديو)
    if getattr(msg, "media_group_id", None) and (
        getattr(msg, "photo", None) or getattr(msg, "video", None)
    ):
        if getattr(msg, "photo", None):
            sess.media_list.append(
                (
                    "photo",
                    msg.photo[-1].file_id,
                    sanitize_text(msg.caption) if msg.caption else None,
                )
            )
            saved_type = "صورة ضمن ألبوم"
        elif getattr(msg, "video", None):
            sess.media_list.append(
                (
                    "video",
                    msg.video.file_id,
                    sanitize_text(msg.caption) if msg.caption else None,
                )
            )
            saved_type = "فيديو ضمن ألبوم"

    # صورة/فيديو مفرد
    if getattr(msg, "photo", None) and not getattr(msg, "media_group_id", None):
        sess.media_list.append(
            (
                "photo",
                msg.photo[-1].file_id,
                sanitize_text(msg.caption) if msg.caption else None,
            )
        )
        saved_type = "صورة"
    if getattr(msg, "video", None) and not getattr(msg, "media_group_id", None):
        sess.media_list.append(
            (
                "video",
                msg.video.file_id,
                sanitize_text(msg.caption) if msg.caption else None,
            )
        )
        saved_type = "فيديو"

    # مرفقات مفردة
    if getattr(msg, "document", None):
        sess.single_attachment = (
            "document",
            msg.document.file_id,
            sanitize_text(msg.caption) if msg.caption else None,
        )
        saved_type = "مستند"
    if getattr(msg, "audio", None):
        sess.single_attachment = (
            "audio",
            msg.audio.file_id,
            sanitize_text(msg.caption) if msg.caption else None,
        )
        saved_type = "ملف صوتي"
    if getattr(msg, "voice", None):
        sess.single_attachment = ("voice", msg.voice.file_id, None)
        saved_type = "رسالة صوتية"

    if not saved_type:
        return

    if sess.stage == "waiting_first_input":
        sess.stage = "collecting"

    hint = build_next_hint(sess, saved_type)
    await push_panel(context, user_id, sess, f"✅ تم حفظ *{saved_type}*.\n{hint}")
    save_state()


# =============================
# Campaign buttons & panel
# =============================
# === on_button (merged) ===
async def on_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if _release_locked():
        await query.answer("⏸️ النشر متوقف مؤقتًا للتحويل الآمن.", show_alert=True)
        return
    data = query.data

    # تجاهل الأزرار التي لها هاندلرات خاصة
    if data.startswith(
        (
            "like:",
            "dislike:",
            "option2:",
            "option3:",
            "option4:",
            "option5:",
            "protect:",
            "panel:",
            "perm:",
            "show_stats:",
            "stop_rebroadcast:",
        )
    ):
        return

    # أجب فورًا لتجنب أخطاء "Query is too old/invalid"
    try:
        await query.answer()
    except BadRequest as e:
        msg = str(e).lower()
        if "too old" in msg or "invalid" in msg:
            return
    except Exception:
        pass

    user_id = query.from_user.id
    s = get_settings(user_id)
    sess = sessions.get(user_id)
    if user_id in _PUBLISHING_USERS:
        return

    if data == "publish_close":
        # UX: closing the publishing menu is a real session termination, not
        # merely hiding inline buttons.  Remove all transient publishing UI so
        # protection/admin commands can be used immediately without stale menus.
        if query.message.chat_id == user_id:
            stale_ids = set()
            if sess:
                for mid in (
                    getattr(sess, "panel_msg_id", None),
                    getattr(sess, "picker_msg_id", None),
                    getattr(sess, "preview_action_msg_id", None),
                ):
                    if mid:
                        stale_ids.add(int(mid))
            stale_ids.add(int(query.message.message_id))
            sessions.pop(user_id, None)
            _PUBLISHING_USERS.discard(user_id)
            for mid in stale_ids:
                try:
                    await context.bot.delete_message(chat_id=user_id, message_id=mid)
                except Exception:
                    try:
                        await context.bot.edit_message_reply_markup(chat_id=user_id, message_id=mid, reply_markup=None)
                    except Exception:
                        pass
            save_state()
        return

    # لوج تشخيصي
    try:
        logger.info("callback_received")
    except Exception:
        logger.exception("CB log failed")

    # لا توجد جلسة
    if not sess:
        await query.message.reply_text(
            "⚠️ لا توجد جلسة حالية. أرسل ok لبدء جلسة نشر جديدة."
        )
        return

    if (
        query.message.chat_id == user_id
        and sess.panel_msg_id is not None
        and query.message.message_id not in {
            sess.panel_msg_id,
            getattr(sess, "picker_msg_id", None),
            getattr(sess, "preview_action_msg_id", None),
        }
        and data != "noop"
    ):
        await query.answer("هذه القائمة قديمة. استخدم أحدث قائمة.", show_alert=True)
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return

    feature = _publishing_button_feature(data)
    if feature and not _feature_allowed(user_id, feature):
        await query.answer(_feature_denial(user_id, feature), show_alert=True)
        return

    if data not in ("cancel", "clear", "noop"):
        restriction = _publishing_restriction(user_id, sess)
        if restriction or (
            not _feature_allowed(user_id, "tools_enabled")
        ):
            await query.message.reply_text(
                restriction or "🔒 أدوات النشر متوقفة لهذا المستخدم."
            )
            return
        if data.startswith(("reactions_", "toggle_reactions")) and (
            not _feature_allowed(user_id, "reactions_feature_enabled")
        ):
            await query.answer(
                "🔒 أدوات التفاعلات متوقفة لهذا المستخدم.", show_alert=True
            )
            return
        if data.startswith(("ssched", "schedule_menu")) and not _feature_allowed(
            user_id, "scheduling_enabled"
        ):
            await query.answer("🔒 الجدولة متوقفة لهذا المستخدم.", show_alert=True)
            return
        if data == "toggle_pin" and not _feature_allowed(
            user_id, "pin_feature_enabled"
        ):
            await query.answer("🔒 التثبيت متوقف لهذا المستخدم.", show_alert=True)
            return

    # ====== قائمة اختيار نمط التفاعلات ======
    if data.startswith("pollui:"):
        if query.message.chat_id != user_id or not _feature_allowed(user_id, "reactions_feature_enabled"):
            await query.answer("إعداد التفاعلات غير متاح.", show_alert=True)
            return
        try:
            _, raw_revision, action = data.split(":", 2)
            revision = int(raw_revision)
        except (TypeError, ValueError):
            await query.answer("هذا الزر غير صالح.", show_alert=True)
            return
        if (sess.poll_ui and sess.poll_ui.get("stage") not in ("reaction", "styles")
                and action not in ("cancel", "back", "back_options", "type:none")
                and not _feature_allowed(user_id, "custom_polls_enabled")):
            await query.answer(_feature_denial(user_id, "custom_polls_enabled"), show_alert=True)
            return
        await _handle_poll_ui_callback(query, context, sess, action, revision)
        return

    if data.startswith("reactions_") and query.message.message_id != sess.panel_msg_id:
        await query.answer("هذه القائمة قديمة. افتح أحدث قائمة.", show_alert=True)
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return

    if data in ("back_main", "preview", "publish", "choose_chats", "schedule_menu"):
        sess.poll_edit_pending = False
    if data == "reactions_menu":
        if not global_settings.get("reactions_feature_enabled", True):
            await query.answer("\u0627\u0644\u062a\u0641\u0627\u0639\u0644\u0627\u062a \u0645\u0639\u0637\u0644\u0629 \u0645\u0646 \u0627\u0644\u0625\u062f\u0627\u0631\u0629.", show_alert=True)
            return
        if sess.campaign_id is not None:
            await query.answer("\u0644\u0627 \u064a\u0645\u0643\u0646 \u062a\u0639\u062f\u064a\u0644 \u0627\u0633\u062a\u0637\u0644\u0627\u0639 \u0645\u0646\u0634\u0648\u0631.", show_alert=True)
            return
        sess.poll_edit_pending = False
        sess.poll_ui = {
            "stage": "reaction",
            "revision": 1,
            "prior_poll": copy.deepcopy(sess.poll),
            "prior_use_reactions": bool(sess.use_reactions),
        }
        await _show_poll_ui(context, user_id, sess)
        return

    if data.startswith("reactions_set:"):
        style = data.split(":", 1)[1]
        if style not in ("thumbs", "faces", "hearts") or sess.campaign_id is not None:
            await query.answer("اختيار التفاعل غير متاح.", show_alert=True)
            return
        sess.reactions_style = style
        s["last_reactions_style"] = style
        if sess.poll_ui:
            sess.poll_ui.update(stage="reaction", revision=int(sess.poll_ui.get("revision", 0)) + 1)
            await _show_poll_ui(context, user_id, sess)
        else:
            await push_panel(context, user_id, sess, "تم تحديث رموز التفاعل الثنائي.")
        save_state()
        return

    if data == "done":
        sess.poll_edit_pending = False
        if getattr(sess, "is_temp_granted", False) and getattr(
            sess, "allowed_chats", set()
        ):
            sess.chosen_chats = set(sess.allowed_chats)
        sess.stage = "ready_options"
        await push_panel(context, user_id, sess, "🎛️ خيارات المنشور")
        save_state()
        return

    # الرجوع لمرحلة التجميع
    if data == "back_to_collect":
        sess.poll_edit_pending = False
        sess.stage = "collecting"
        await push_panel(context, user_id, sess, "✍️ عدّل النص أو الوسائط، ثم اضغط تم. جميع اختياراتك السابقة محفوظة.")
        save_state()
        return

    # مسح المدخلات
    if data == "clear":
        old_sess = sess
        new_sess = Session(
            stage="waiting_first_input",
            use_reactions=s.get("default_reactions_enabled", True),
            rebroadcast_interval_seconds=global_settings["rebroadcast_interval_seconds"],
            rebroadcast_total=global_settings["rebroadcast_total"],
            schedule_active=False,
            allowed_chats=set(old_sess.allowed_chats),
            chosen_chats=set(old_sess.allowed_chats) if old_sess.is_temp_granted else set(),
            is_temp_granted=old_sess.is_temp_granted,
            granted_by=old_sess.granted_by,
        )
        new_sess.panel_msg_id = old_sess.panel_msg_id
        new_sess.preview_action_msg_id = getattr(old_sess, "preview_action_msg_id", None)
        sessions[user_id] = new_sess
        await push_panel(context, user_id, new_sess, "\u062a\u0645 \u0645\u0633\u062d \u0645\u062d\u062a\u0648\u0649 \u0627\u0644\u0645\u0633\u0648\u062f\u0629. \u0623\u0631\u0633\u0644 \u0627\u0644\u0645\u062d\u062a\u0648\u0649 \u0627\u0644\u062c\u062f\u064a\u062f.")
        save_state()
        return

    if data == "cancel":
        for message_id in (sess.panel_msg_id, sess.preview_action_msg_id):
            if message_id and message_id != query.message.message_id:
                try:
                    await context.bot.delete_message(chat_id=user_id, message_id=message_id)
                except Exception:
                    pass
        sessions.pop(user_id, None)
        try:
            await query.edit_message_text(text="✅ تم إنهاء جلسة النشر وإزالة المسودة من الجلسة.", reply_markup=None)
        except Exception:
            await query.message.reply_text("\u062a\u0645 \u0625\u0646\u0647\u0627\u0621 \u062c\u0644\u0633\u0629 \u0627\u0644\u0646\u0634\u0631.")
        save_state()
        return

    if data == "toggle_reactions":
        if not global_settings.get("reactions_feature_enabled", True):
            await query.answer("❌ التفاعلات مُعطّلة من لوحة المسؤول.", show_alert=True)
            return
        sess.use_reactions = not bool(sess.use_reactions)
        await push_panel(context, user_id, sess, "✅ تم ضبط التفاعلات.")
        save_state()
        return

    # تبديل التثبيت (يحترم التعطيل المركزي)
    if data == "toggle_pin":
        if not global_settings.get("pin_feature_enabled", True):
            await query.answer("📌 خيار التثبيت مُعطّل مركزيًا.", show_alert=True)
            return
        sess.pin_enabled = not bool(getattr(sess, "pin_enabled", True))
        await push_panel(context, user_id, sess, "✅ تم ضبط خيار التثبيت.")
        save_state()
        return

    # قائمة جدولة الإعادة
    if data == "schedule_menu":
        if not global_settings.get("scheduling_enabled", True):
            await push_panel(context, user_id, sess, "\u0627\u0644\u062c\u062f\u0648\u0644\u0629 \u0645\u062a\u0648\u0642\u0641\u0629 \u0645\u0631\u0643\u0632\u064a\u0627\u064b.")
        elif global_settings.get("schedule_locked", False):
            hours = max(1, int(global_settings["rebroadcast_interval_seconds"])) // 3600
            await push_panel(context, user_id, sess, f"\u0627\u0644\u062c\u062f\u0648\u0644\u0629 \u0645\u0642\u0641\u0644\u0629 \u0645\u0631\u0643\u0632\u064a\u0627\u064b: \u0643\u0644 {hours} \u0633\u0627\u0639\u0629\u060c {global_settings['rebroadcast_total']} \u0645\u0631\u0627\u062a.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("\u0631\u062c\u0648\u0639", callback_data="back_main")]]))
        else:
            schedule_label = "\u0645\u0641\u0639\u0644\u0629" if sess.schedule_active else "\u063a\u064a\u0631 \u0645\u0641\u0639\u0644\u0629"
            await push_panel(context, user_id, sess, f"\u0627\u0644\u0625\u0639\u062f\u0627\u062f \u0627\u0644\u062d\u0627\u0644\u064a: \u0643\u0644 {sess.rebroadcast_interval_seconds // 3600} \u0633\u0627\u0639\u0629\u060c {sess.rebroadcast_total} \u0645\u0631\u0627\u062a.\n\u0627\u0644\u062d\u0627\u0644\u0629: {schedule_label}", reply_markup=build_session_schedule_keyboard(sess, user_id))
        return

    if data.startswith("ssched_count:") or data.startswith("ssched_int:"):
        if global_settings.get("schedule_locked", False) or not global_settings.get("scheduling_enabled", True):
            await query.answer("\u0627\u0644\u062c\u062f\u0648\u0644\u0629 \u0645\u0642\u0641\u0644\u0629 \u0623\u0648 \u0645\u062a\u0648\u0642\u0641\u0629.", show_alert=True)
            return
        try:
            value = int(data.split(":", 1)[1])
        except ValueError:
            await query.answer("\u0642\u064a\u0645\u0629 \u063a\u064a\u0631 \u0635\u062d\u064a\u062d\u0629.", show_alert=True)
            return
        if data.startswith("ssched_count:"):
            sess.rebroadcast_total = max(0, value)
        else:
            sess.rebroadcast_interval_seconds = max(1, value)
        hours = max(1, int(sess.rebroadcast_interval_seconds)) // 3600
        await push_panel(context, user_id, sess, f"\u0627\u0644\u0625\u0639\u062f\u0627\u062f \u0627\u0644\u062d\u0627\u0644\u064a: \u0643\u0644 {hours} \u0633\u0627\u0639\u0629\u060c {sess.rebroadcast_total} \u0645\u0631\u0627\u062a.", reply_markup=build_session_schedule_keyboard(sess, user_id))
        save_state()
        return

    if data == "sschedule_done":
        if global_settings.get("schedule_locked", False) or not global_settings.get(
            "scheduling_enabled", True
        ):
            await query.answer("⏱️ الجدولة مقفلة أو معطّلة مركزيًا.", show_alert=True)
            return
        sess.schedule_active = True
        try:
            await context.bot.delete_message(
                chat_id=user_id, message_id=query.message.message_id
            )
        except Exception:
            pass
        await push_panel(
            context,
            user_id,
            sess,
            f"✅ تم تفعيل الإعادة: كل {sess.rebroadcast_interval_seconds // 3600} ساعة × {sess.rebroadcast_total} مرة.",
        )
        save_state()
        return

    if data == "noop":
        return

    # اختيار الوجهات
    if data == "choose_chats":
        if getattr(sess, "is_temp_granted", False) and getattr(sess, "allowed_chats", set()):
            sess.chosen_chats = set(sess.allowed_chats)
            await push_panel(context, user_id, sess, "\u0627\u0644\u0648\u062c\u0647\u0629 \u0645\u062d\u062f\u062f\u0629 \u0648\u0641\u0642 \u0627\u0644\u062a\u0641\u0648\u064a\u0636.")
            save_state()
            return
        admin_chat_ids = await list_authorized_chats(context, user_id)
        if not admin_chat_ids:
            await push_panel(context, user_id, sess, "\u0644\u0627 \u062a\u0648\u062c\u062f \u0648\u062c\u0647\u0627\u062a \u0645\u062a\u0627\u062d\u0629 \u0644\u0643. \u0633\u062c\u0651\u0644 \u0627\u0644\u0628\u0648\u062a \u0641\u064a \u0627\u0644\u0645\u062c\u0645\u0648\u0639\u0629 \u0627\u0644\u0645\u0633\u0645\u0648\u062d\u0629 \u0623\u0648\u0644\u0627\u064b.")
            return
        s_user = get_settings(user_id)
        active_ids = [cid for cid in admin_chat_ids if cid not in s_user.get("disabled_chats", set())]
        if not active_ids:
            await push_panel(context, user_id, sess, "\u0643\u0644 \u0627\u0644\u0648\u062c\u0647\u0627\u062a \u0627\u0644\u0645\u0635\u0631\u0651\u062d \u0628\u0647\u0627 \u0645\u0639\u0637\u0644\u0629 \u062d\u0627\u0644\u064a\u0627\u064b.")
            return
        sess.stage = "choosing_chats"
        sess.picker_page = 0
        await push_panel(context, user_id, sess, "\u0627\u062e\u062a\u0631 \u0627\u0644\u0648\u062c\u0647\u0627\u062a \u0627\u0644\u0645\u0633\u062a\u0647\u062f\u0641\u0629 (\u0645\u062c\u0645\u0648\u0639\u0629 \u0623\u0648 \u0642\u0646\u0627\u0629):", reply_markup=build_chats_keyboard(active_ids, sess.chosen_chats, s_user, sess.picker_page))
        sess.picker_msg_id = sess.panel_msg_id
        save_state()
        return

    if data.startswith("chats_page:"):
        if sess.stage != "choosing_chats":
            return
        try:
            page = int(data.split(":", 1)[1])
        except ValueError:
            return
        source_ids = (
            list(sess.allowed_chats)
            if getattr(sess, "is_temp_granted", False)
            else await list_authorized_chats(context, user_id)
        )
        s_user = get_settings(user_id)
        active_ids = [cid for cid in source_ids if cid not in s_user.get("disabled_chats", set())]
        page_count = max(1, (len(set(active_ids)) + 9) // 10)
        if not 0 <= page < page_count:
            await query.answer("رقم الصفحة خارج النطاق المتاح.", show_alert=True)
            return
        sess.picker_page = page
        await push_panel(
            context, user_id, sess, "اختر المجموعات المطلوبة:",
            reply_markup=build_chats_keyboard(active_ids, sess.chosen_chats, s_user, page),
        )
        sess.picker_msg_id = sess.panel_msg_id
        return

    if data.startswith("toggle_chat:"):
        if sess.stage != "choosing_chats":
            return
        try:
            cid = int(data.split(":", 1)[1])
        except ValueError:
            return

        # منع اختيار غير المجموعة الممنوحة عند وجود منحة مؤقتة
        if getattr(sess, "is_temp_granted", False) and (
            cid not in getattr(sess, "allowed_chats", set())
        ):
            await query.answer(
                "هذه الصلاحية مقيدة بالوجهات الممنوحة فقط.", show_alert=True
            )
            return

        # إعادة البناء من المصدر الصحيح
        if getattr(sess, "is_temp_granted", False):
            source_ids = list(sess.allowed_chats)
        else:
            source_ids = await list_authorized_chats(context, user_id)

        s_user = get_settings(user_id)
        active_ids = [
            i for i in source_ids if i not in s_user.get("disabled_chats", set())
        ]
        if cid not in active_ids:
            await query.answer("🔒 هذه الوجهة غير مصرح بها أو معطلة.", show_alert=True)
            return
        if cid in sess.chosen_chats:
            sess.chosen_chats.remove(cid)
        else:
            sess.chosen_chats.add(cid)

        await push_panel(context, user_id, sess, "\u0627\u062e\u062a\u0631 \u0627\u0644\u0648\u062c\u0647\u0627\u062a \u0627\u0644\u0645\u0633\u062a\u0647\u062f\u0641\u0629:", reply_markup=build_chats_keyboard(active_ids, sess.chosen_chats, s_user, sess.picker_page))
        sess.picker_msg_id = sess.panel_msg_id
        save_state()
        return

    if data == "select_all":
        if sess.stage != "choosing_chats":
            return
        if getattr(sess, "is_temp_granted", False):
            source_ids = list(sess.allowed_chats)
        else:
            source_ids = await list_authorized_chats(context, user_id)

        s_user = get_settings(user_id)
        sess.chosen_chats = set(
            i for i in source_ids if i not in s_user.get("disabled_chats", set())
        )
        await delete_picker_if_any(context, user_id, sess)
        sess.stage = "ready_options"
        if getattr(sess, "pending_destination_preview", False) and sess.chosen_chats:
            sess.pending_destination_preview = False
            await send_preview(
                update, context, sess,
                hide_links=get_settings(user_id).get("hide_links_default", False),
            )
        else:
            await push_panel(
                context, user_id, sess, "✅ تم تحديد جميع الوجهات (المسموح بها فقط)."
            )
        save_state()
        return

    if data == "done_chats":
        if not sess.chosen_chats:
            await query.answer("\u0627\u062e\u062a\u0631 \u0648\u062c\u0647\u0629 \u0648\u0627\u062d\u062f\u0629 \u0639\u0644\u0649 \u0627\u0644\u0623\u0642\u0644.", show_alert=True)
            return
        await delete_picker_if_any(context, user_id, sess)
        sess.stage = "ready_options"
        if getattr(sess, "pending_destination_preview", False):
            sess.pending_destination_preview = False
            await send_preview(
                update, context, sess,
                hide_links=get_settings(user_id).get("hide_links_default", False),
            )
        else:
            await push_panel(context, user_id, sess, "\U0001f39b\ufe0f \u062a\u0645 \u062d\u0641\u0638 \u0627\u062e\u062a\u064a\u0627\u0631 \u0627\u0644\u0648\u062c\u0647\u0627\u062a.")
        save_state()
        return

    if data == "back_main":
        # تنظيف رسالة اللائحة إن وُجدت + العودة للوحة الرئيسية
        try:
            if (
                getattr(sess, "panel_msg_id", None)
                and query.message
                and (query.message.message_id != sess.panel_msg_id)
            ):
                await context.bot.delete_message(
                    chat_id=query.message.chat_id, message_id=query.message.message_id
                )
        except Exception:
            pass
        await delete_picker_if_any(context, user_id, sess)
        sess.stage = "ready_options"
        await push_panel(context, user_id, sess, "🎛️ عدنا للخيارات.")
        save_state()
        return

    # معاينة
    if data == "preview":
        await send_preview(
            update,
            context,
            sess,
            hide_links=get_settings(user_id).get("hide_links_default", False),
        )
        return

    # ====== النشر ======
    # نشر (عدم الحجب) مع حفظ معرف الحملة وخيارات رد الفعل
    if data == "publish":
        if query.message.message_id != getattr(sess, "preview_action_msg_id", None) or not sess.chosen_chats or not (str(sess.text or "").strip() or sess.media_list or sess.single_attachment):
            await query.message.reply_text("اختر الوجهات وعاين المحتوى قبل النشر.")
            return
        if sess.stage == "publishing":
            await query.message.reply_text(
                "⚠️ توجد عملية نشر سابقة غير مكتملة. راجع المنشورات قبل بدء جلسة جديدة."
            )
            return
        if user_id in _PUBLISHING_USERS:
            return
        _PUBLISHING_USERS.add(user_id)
        task_started = False
        try:
            if global_settings.get("maintenance_mode", False):
                await send_maintenance_notice(context.bot, user_id)
                return

            # في حالة التصريح: اجبر الوجهة على الممنوحة
            if getattr(sess, "is_temp_granted", False) and getattr(
                sess, "allowed_chats", set()
            ):
                sess.chosen_chats = set(sess.allowed_chats)

            if not getattr(sess, "chosen_chats", set()):
                await query.message.reply_text(
                    "⚠️ لا توجد وجهة للنشر.\nيرجى اختيار مجموعة أو قناة من «اختيار الوجهات».",
                    reply_markup=InlineKeyboardMarkup(
                        [[InlineKeyboardButton("⬅️ رجوع", callback_data="back_main")]]
                    ),
                )
                return

            # ⛳ احترام قرارات لوحة المسؤول: تفاعلات/تثبيت/جدولة
            s_user = get_settings(user_id)

            # Apply policy at delivery; retain the draft's preferences for restoration.
            allow_schedule = _feature_allowed(user_id, "scheduling_enabled")
            if global_settings.get("schedule_locked", False):
                (
                    sess.schedule_active,
                    sess.rebroadcast_interval_seconds,
                    sess.rebroadcast_total,
                ) = _effective_schedule_options(sess, user_id)

            # 🔐 إذونات المشرفين + الوجهات المعطّلة: صفِّ الوجهات قبل الإرسال
            orig = list(sess.chosen_chats or [])
            allowed: List[int] = []
            disabled_skipped: List[int] = []
            blocked_skipped: List[int] = []
            for cid in orig:
                if cid in s_user.get("disabled_chats", set()):
                    disabled_skipped.append(cid)
                    continue
                blocked = group_permissions.setdefault(cid, {}).setdefault(
                    "blocked_admins", set()
                )
                if user_id in blocked:
                    blocked_skipped.append(cid)
                    continue
                allowed.append(cid)
            sess.chosen_chats = set(allowed)

            # أخطر بالمستبعد
            try:
                msgs = []
                if disabled_skipped:
                    names = ", ".join(
                        known_chats.get(x, {}).get("title", str(x))
                        for x in disabled_skipped
                    )
                    msgs.append(f"⚠️ الوجهات المُعطّلة مركزيًا: {names}")
                if blocked_skipped:
                    names = ", ".join(
                        known_chats.get(x, {}).get("title", str(x))
                        for x in blocked_skipped
                    )
                    msgs.append(f"🚫 محظور لك النشر على: {names}")
                if msgs:
                    await query.message.reply_text("\n".join(msgs))
            except Exception:
                pass

            if not sess.chosen_chats:
                await query.message.reply_text(
                    "⛔ لا توجد وجهات متاحة بعد تطبيق قيود المسؤول."
                )
                return

            # توليد campaign_id أول مرة
            if sess.campaign_id is None:
                sess.campaign_id = new_campaign_id()
                campaign_messages.setdefault(sess.campaign_id, [])
                campaign_counters.setdefault(
                    sess.campaign_id, {"like": 0, "dislike": 0, "voters": {}}
                )

            if (
                sess.poll is not None
                and "poll" not in campaign_counters[sess.campaign_id]
            ):
                campaign_counters[sess.campaign_id]["poll"] = copy.deepcopy(
                    poll_options.validate(sess.poll)
                )
            # نمط التفاعلات للحملة (يُحفظ)
            try:
                if "campaign_styles" in globals():
                    style = getattr(
                        sess,
                        "reactions_style",
                        s_user.get("last_reactions_style", "thumbs"),
                    )
                    globals()["campaign_styles"][sess.campaign_id] = style
            except Exception:
                pass

            # استخدم نص الدعوة من لوحة المسؤول إن تم تحديده
            try:
                rp = global_settings.get("reaction_prompt_text")
                if rp:
                    s_user["reaction_prompt_text"] = rp
            except Exception:
                pass

            save_state()

            # Persist intent before any network send; do not auto-replay it.
            _remember_campaign_access(sess.campaign_id, user_id, sess.granted_by)
            campaign_access[sess.campaign_id]["reactions_enabled"] = bool(
                sess.use_reactions
            )
            sess.stage = "publishing"
            if not save_state(sync=True):
                sess.stage = "ready_options"
                raise RuntimeError("Could not persist publication intent")
            if not await _confirm_remote_state(context.bot):
                await query.message.reply_text(
                    "⚠️ لم يتأكد حفظ نية النشر في مجموعة النسخ؛ لم يبدأ إرسال المحتوى."
                )
                return
            # نشر كـ Task
            task = _background_task(
                _publish_and_report(
                    context,
                    user_id,
                    sess,
                    allow_schedule,
                    s_user.get("hide_links_default", False),
                )
            )
            task.add_done_callback(lambda _: _PUBLISHING_USERS.discard(user_id))
            task_started = True
            await query.message.reply_text("🚀 بدأ النشر… سأرسل لك النتائج قريبًا.")
            return
        finally:
            if not task_started:
                _PUBLISHING_USERS.discard(user_id)


async def _publish_and_report(
    context: ContextTypes.DEFAULT_TYPE,
    user_id: int,
    sess: "Session",
    allow_schedule: bool,
    hide_links: bool,
):
    sent_count = 0
    errors = []

    try:
        # الإرسال الفعلي
        result = await publish_to_chats(
            context, user_id, sess, is_rebroadcast=False, hide_links=hide_links
        )
        sent_count, errors = (
            result if isinstance(result, tuple) else (0, ["تعذّر تحديد نتيجة النشر."])
        )
    except Exception as e:
        sent_count = 0
        if getattr(sess, "_published_chat_ids", []) or getattr(
            sess, "_delivery_incomplete_chats", set()
        ):
            sess._publication_uncertain = True
        logger.error("Publication failed (%s)", type(e).__name__)
        errors = ["❌ حدث خطأ أثناء النشر. بقيت المسودة محفوظة لإعادة المحاولة."]

    uncertain = getattr(sess, "_publication_uncertain", False)
    # ✅ بعد إتمام النشر بنجاح: احذف أزرار (نشر/إلغاء) من رسالة المعاينة فقط
    #    (نترك رسالة المعاينة نفسها كما هي)
    try:
        if sent_count > 0:
            mid = getattr(sess, "preview_action_msg_id", None)
            if mid:
                await context.bot.edit_message_reply_markup(
                    chat_id=user_id, message_id=mid, reply_markup=None
                )
                sess.preview_action_msg_id = None
                save_state()
    except Exception:
        pass

    # أعد نتيجة موجزة للمالك
    result_text = (
        f"✅ تم النشر في {sent_count} وجهة."
        if sent_count
        else "⚠️ لم يتم النشر في أي وجهة."
    )
    if errors:
        result_text += "\n\n" + "\n".join(errors)
    if uncertain:
        result_text += (
            "\n\u26a0\ufe0f \u0642\u062f \u062a\u0643\u0648\u0646 \u0628\u0639\u0636 \u0627\u0644\u0631\u0633\u0627\u0626\u0644 \u0648\u0635\u0644\u062a \u062c\u0632\u0626\u064a\u064b\u0627 \u0623\u0648 \u062f\u0648\u0646 \u062a\u0623\u0643\u064a\u062f. "
            "\u0623\u0648\u0642\u0641\u062a \u0625\u0639\u0627\u062f\u0629 \u0627\u0644\u0625\u0631\u0633\u0627\u0644 \u0648\u0627\u0644\u062c\u062f\u0648\u0644\u0629 \u062d\u0641\u0627\u0638\u064b\u0627 \u0639\u0644\u0649 \u0633\u0644\u0627\u0645\u0629 \u0627\u0644\u0646\u0634\u0631. "
            "\u0631\u0627\u062c\u0639 \u0627\u0644\u0648\u062c\u0647\u0627\u062a \u0642\u0628\u0644 \u0627\u0644\u0625\u0644\u063a\u0627\u0621 \u0623\u0648 \u0625\u0646\u0634\u0627\u0621 \u0646\u0634\u0631 \u062c\u062f\u064a\u062f."
        )

    try:
        await context.bot.send_message(chat_id=user_id, text=result_text)
    except Exception:
        pass

    # أرسل لوحة الحملة (إن وُجدت حملة) وربما لمن منح التصريح
    try:
        if sess.campaign_id is not None:
            await send_campaign_panel(
                context,
                user_id,
                sess.campaign_id,
                also_to=getattr(sess, "granted_by", None),
            )
    except Exception:
        pass

    # جدولة الإعادات إن مطابقة للشروط
    try:
        if (
            sent_count > 0
            and not uncertain
            and allow_schedule
            and getattr(sess, "schedule_active", False)
        ):
            await schedule_rebroadcast(
                context.application,
                user_id,
                sess,
                interval_seconds=getattr(sess, "rebroadcast_interval_seconds", 0),
                total_times=getattr(sess, "rebroadcast_total", 0),
            )
    except Exception:
        logger.exception("Could not schedule campaign %s", sess.campaign_id)
        try:
            await context.bot.send_message(
                chat_id=user_id,
                text="⚠️ اكتمل النشر لكن تعذّر تثبيت الجدولة. راجع لوحة الحملة قبل إعادة المحاولة.",
            )
        except TelegramError:
            pass

    if sent_count > 0 or uncertain:
        grant = temp_grants.get(user_id)
        if grant:
            grant["used"] = True
        if uncertain:
            sess.stage = "publishing"
        elif sessions.get(user_id) is sess:
            sessions.pop(user_id, None)
    else:
        sess.stage = "ready_options"
    save_state(sync=True)
    if not await _confirm_remote_state(context.bot):
        await context.bot.send_message(
            chat_id=user_id,
            text="⚠️ نتائج النشر محفوظة محلياً، لكن النسخ إلى تيليجرام لم يتأكد. لا تعِد إرسال الحملة؛ راجع النسخ الاحتياطي.",
        )


def _campaign_schedule_lines(campaign_id=None):
    """Render persisted deadlines on demand; no countdown polling job is needed."""
    records = [
        (name, rec)
        for name, rec in active_rebroadcasts.items()
        if campaign_id is None or rec["payload"].get("campaign_id") == campaign_id
    ]
    lines = []
    now = time.time()
    for _, rec in records[:10]:
        payload = rec["payload"]
        state = (
            "\u0645\u0639\u0644\u0651\u0642 \u0644\u0644\u062a\u062d\u0648\u064a\u0644 \u0627\u0644\u0622\u0645\u0646"
            if _release_locked()
            else "\u0645\u062a\u0648\u0642\u0641"
            if global_settings.get("maintenance_mode", False)
            or not _feature_allowed(payload.get("owner_id"), "scheduling_enabled")
            or not _feature_allowed(payload.get("owner_id"), "publishing_enabled")
            else "\u0628\u0627\u0646\u062a\u0638\u0627\u0631 \u0627\u0644\u0627\u0633\u062a\u0639\u0627\u062f\u0629"
            if rec.get("recovery_issue")
            else "\u062c\u0627\u0631\u064d"
            if rec.get("in_flight")
            else "\u0645\u062c\u062f\u0648\u0644"
        )
        lines.append(
            f"\U000023f1\ufe0f #{payload.get('campaign_id')} \u2022 {state} \u2022 \u0627\u0644\u0645\u062a\u0628\u0642\u064a {payload.get('left', '?')}/{payload.get('total', '?')}"
        )
        if "next_run_at" not in rec:
            lines.append("\u0627\u0644\u0645\u0648\u0639\u062f \u063a\u064a\u0631 \u0645\u0648\u062b\u0648\u0642\u061b \u0644\u0646 \u064a\u064f\u062e\u062a\u0631\u0639 \u0645\u0648\u0639\u062f \u0628\u062f\u064a\u0644.")
            continue
        deadline = _schedule_timestamp(rec["next_run_at"])
        remaining = max(0, int(deadline - now))
        hours, remainder = divmod(remaining, 3600)
        minutes, seconds = divmod(remainder, 60)
        lines.append(
            f"\u0627\u0644\u0645\u0648\u0639\u062f: {ksa_time(datetime.fromtimestamp(deadline, timezone.utc))} \u2022 \u0627\u0644\u0639\u062f \u0627\u0644\u062a\u0646\u0627\u0632\u0644\u064a: {hours}\u0633 {minutes}\u062f {seconds}\u062b"
        )
    if len(records) > 10:
        lines.append(f"\u2026 \u0648\u0639\u062f\u062f {len(records) - 10} \u0645\u0647\u0627\u0645 \u0625\u0636\u0627\u0641\u064a\u0629 \u0645\u062d\u0641\u0648\u0638\u0629.")
    return lines

def build_status_block(sess: Session, *, allow_schedule: bool, user_id=None) -> str:
    parts = [status_text(sess, user_id)]
    if allow_schedule and getattr(sess, "schedule_active", False):
        parts.append("سيتم جدولة الإعادات بعد النشر.")
    return "\n".join(parts)


async def send_campaign_panel(
    context: ContextTypes.DEFAULT_TYPE,
    user_id: int,
    campaign_id: Optional[int],
    also_to: Optional[int] = None,
):
    if not campaign_id:
        return
    _remember_campaign_access(campaign_id, user_id, also_to)
    save_state()
    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "📊 عرض التقييم", callback_data=f"show_stats:{campaign_id}"
                )
            ],
            [
                InlineKeyboardButton(
                    "⏹️ إيقاف الإعادة",
                    callback_data=f"stop_rebroadcast:{user_id}:{campaign_id}",
                )
            ],
        ]
    )
    try:
        await context.bot.send_message(
            chat_id=user_id, text=f"📋 لوحة المنشور #{campaign_id}", reply_markup=kb
        )
    except Exception:
        pass
    if also_to and also_to != user_id:
        try:
            await context.bot.send_message(
                chat_id=also_to,
                text=f"📋 لوحة المنشور #{campaign_id} (نسخة للمسئول)",
                reply_markup=kb,
            )
        except Exception:
            pass


# =============================
# Reactions 👍👎
# =============================


# حذف رسالة لاحقًا عبر JobQueue


# =============================
# Reactions 👍👎
# =============================


_VOTE_BACKGROUND_TASKS = set()


def _start_vote_background_task(coro, name):
    task = asyncio.create_task(coro, name=name)
    _VOTE_BACKGROUND_TASKS.add(task)
    task.add_done_callback(_VOTE_BACKGROUND_TASKS.discard)
    return task


async def _send_vote_thanks(context, chat_id, message_id, user, config, action):
    try:
        mention = getattr(user, "mention_html", None)
        name = mention() if callable(mention) else html.escape(
            getattr(user, "full_name", "\u0635\u062f\u064a\u0642\u0646\u0627")
        )
        option = config["options"][poll_options.KEYS.index(action)]
        reaction = option.get("emoji") or option.get("text") or action
        thank = await context.bot.send_message(
            chat_id=chat_id,
            text=f"\U0001f49b \u0634\u0643\u0631\u064b\u0627 {name} \u0639\u0644\u0649 \u062a\u0641\u0627\u0639\u0644\u0643 {html.escape(str(reaction))}!",
            reply_to_message_id=message_id,
            parse_mode="HTML",
        )
        queue = getattr(context.application, "job_queue", None)
        if queue is not None:
            queue.run_once(
                _delete_vote_thank,
                when=60,
                data={"chat_id": chat_id, "message_id": thank.message_id},
                name=f"vote_thanks_{chat_id}_{thank.message_id}",
                job_kwargs={"misfire_grace_time": 300},
            )
    except TelegramError:
        logger.info("تعذر إرسال رسالة شكر التصويت؛ حُفظ الاختيار دون تكرار احتسابه")


def _schedule_vote_keyboard_sync(
    context, campaign_id, chat_id, message_id, display_message=None
):
    async def synchronize():
        try:
            if campaign_id is not None:
                await _sync_campaign_keyboards(
                    context,
                    campaign_id,
                    priority_pair=(chat_id, message_id),
                    display_message=display_message,
                )
            else:
                await _sync_single_keyboard(
                    context, chat_id, message_id, display_message=display_message
                )
        except Exception:
            logger.exception("تعذر تحديث أزرار التصويت بعد حفظ الاختيار")

    _start_vote_background_task(synchronize(), "vote-keyboard-sync")


async def handle_reactions(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if _release_locked():
        await query.answer("⏸️ التصويت متوقف للتحويل الآمن.", show_alert=True)
        return
    try:
        action, cid, mid = query.data.split(":")
        chat_id, message_id = int(cid), int(mid)
        if action not in poll_options.KEYS or query.message.chat_id != chat_id:
            return
    except (AttributeError, TypeError, ValueError):
        return
    if not global_settings.get("reactions_feature_enabled", True):
        await query.answer("⏸️ التفاعلات متوقفة من لوحة الإدارة.", show_alert=True)
        return
    campaign_id = message_to_campaign.get((chat_id, message_id))
    if campaign_id is not None and not _campaign_reactions_allowed(campaign_id):
        await query.answer("⏸️ التفاعلات متوقفة لحملة هذا المستخدم.", show_alert=True)
        return
    if campaign_id is not None:
        primary = campaign_counters.get(campaign_id)
        message_id = campaign_base_msg.get((campaign_id, chat_id), message_id)
        style = campaign_styles.get(campaign_id, "thumbs")
    else:
        primary = reactions_counters.get((chat_id, message_id))
        style = reaction_style_by_message.get((chat_id, message_id), "thumbs")
    if primary is None or not isinstance(primary.get("voters"), dict):
        await query.answer("تعذر استعادة حالة التصويت؛ لم يُعد ضبطها.", show_alert=True)
        return
    config = poll_options.configuration(primary, _get_reaction_pair(style))
    if action not in poll_options.KEYS[: len(config["options"])]:
        return
    key = (chat_id, message_id)
    before = copy.deepcopy(primary)
    before_poll_sources = copy.deepcopy(
        {
            key: campaign_counters[campaign_id].get(key)
            for key in ("poll_display_sources", "poll_display_posts")
        }
    ) if campaign_id is not None else None
    poll_source_added = False
    previous_prompts = copy.deepcopy(reaction_prompt_messages.get(key))
    prompt_added = False
    if campaign_id is None and query.message.message_id != message_id:
        prompts = reaction_prompt_messages.setdefault(key, [])
        if query.message.message_id not in prompts:
            prompts.append(query.message.message_id)
            prompt_added = True
    # A campaign voter can change from ANY destination. Move the existing
    # attributed selection in its original per-chat ledger, never duplicate it.
    locals_before = {}
    user_key = str(query.from_user.id)
    thank_voter_once = False
    try:
        if campaign_id is not None:
            if _get_campaign_poll_source(
                primary, chat_id, query.message.message_id
            ) is None:
                poll_source_added = _store_campaign_poll_source(
                    primary, chat_id, query.message.message_id, query.message
                )
            poll_source_added = _share_campaign_source_with_base_copies(
                primary, campaign_id, chat_id, query.message.message_id
            ) or poll_source_added
        changed = poll_options.select(primary, query.from_user.id, action)
        thanks_sent = primary.get("thanks_sent", {})
        thank_voter_once = bool(changed) and user_key not in thanks_sent
        if thank_voter_once:
            # Persist the send intent with the vote before calling Telegram so
            # a repeated callback or restart cannot duplicate the message.
            primary.setdefault("thanks_sent", {})[user_key] = True
        if changed and campaign_id is not None:
            for (camp, cid), base in list(campaign_base_msg.items()):
                if camp != campaign_id:
                    continue
                local_key = (cid, base)
                local = reactions_counters.get(local_key)
                if local and (
                    query.from_user.id in local.get("voters", {})
                    or str(query.from_user.id) in local.get("voters", {})
                ):
                    locals_before[local_key] = copy.deepcopy(local)
                    poll_options.select(local, query.from_user.id, action)
            if (
                not locals_before
                and query.from_user.id not in before["voters"]
                and str(query.from_user.id) not in before["voters"]
            ):
                locals_before[key] = copy.deepcopy(reactions_counters.get(key))
                local = reactions_counters.setdefault(
                    key, {"like": 0, "dislike": 0, "voters": {}}
                )
                poll_options.select(local, query.from_user.id, action)
        if (
            changed or prompt_added or thank_voter_once or poll_source_added
        ) and not save_state(sync=True):
            raise ValueError("Local checkpoint failed")
    except (ValueError, KeyError, TypeError):
        primary.clear()
        primary.update(before)
        if campaign_id is not None and poll_source_added:
            for name in ("poll_display_sources", "poll_display_posts"):
                primary.pop(name, None)
                if before_poll_sources.get(name) is not None:
                    primary[name] = before_poll_sources[name]
        if prompt_added:
            if previous_prompts is None:
                reaction_prompt_messages.pop(key, None)
            else:
                reaction_prompt_messages[key] = previous_prompts
        for local_key, previous in locals_before.items():
            if previous is None:
                reactions_counters.pop(local_key, None)
            else:
                reactions_counters[local_key] = previous
        await query.answer("تعذر حفظ الاختيار بأمان؛ لم تُغير الأصوات.", show_alert=True)
        return
    try:
        await query.answer("تم تسجيل اختيارك." if changed else "هذا اختيارك الحالي.")
    except BadRequest:
        pass
    if changed:
        _schedule_vote_keyboard_sync(
            context, campaign_id, chat_id, query.message.message_id,
            display_message=query.message,
        )
    if thank_voter_once:
        await _send_vote_thanks(
            context, chat_id, message_id, query.from_user, config, action
        )

async def _delete_vote_thank(context):
    job = getattr(context, "job", None)
    data = getattr(job, "data", None) or {}
    try:
        await context.bot.delete_message(
            chat_id=data["chat_id"], message_id=data["message_id"]
        )
    except TelegramError:
        logger.debug("تعذر حذف رسالة شكر التصويت بعد انتهاء مدتها")


async def _sync_campaign_keyboards(
    context, campaign_id, priority_pair=None, display_message=None
):
    """Pace synchronization; voting stays on publications, never legacy prompts."""
    _DIRTY_CAMPAIGNS.add(campaign_id)
    lock = _CAMPAIGN_SYNC_LOCKS.setdefault(campaign_id, asyncio.Lock())
    if lock.locked():
        return
    async with lock:
        if campaign_id not in campaign_counters:
            logger.warning("keyboard_held_missing_aggregate campaign=%s", campaign_id)
            return
        for _ in range(2):
            complete = True
            before = copy.deepcopy(campaign_counters[campaign_id])
            bases = set(campaign_messages.get(campaign_id, []))
            originals = {
                (cid, mid)
                for (camp, cid), mid in campaign_base_msg.items()
                if camp == campaign_id
            }
            bases.update(originals)
            prompts = set(campaign_prompt_msgs.get(campaign_id, []))
            targets = {pair: False for pair in prompts}
            targets.update({pair: True for pair in bases})
            for cid, mid in sorted(
                targets,
                key=lambda pair: (
                    pair != priority_pair,
                    pair not in originals,
                    pair[1],
                    pair[0],
                ),
            ):
                base_mid = campaign_base_msg.get((campaign_id, cid), mid)
                display_source = _get_campaign_poll_source(
                    campaign_counters[campaign_id], cid, mid
                )
                try:
                    ok = await _edit_voting_keyboard(
                        context.bot,
                        cid,
                        mid,
                        lambda cid=cid, base_mid=base_mid, attach=targets[cid, mid]: (
                            _voting_keyboard(cid, base_mid, campaign_id, attach)
                        ),
                        content_factory=(
                            lambda source=display_source, cid=cid, mid=mid: (
                                _poll_total_edit(
                                    source, campaign_counters[campaign_id]
                                )
                                if source is not None
                                else (
                                    _poll_total_edit(
                                        display_message,
                                        campaign_counters[campaign_id],
                                    )
                                    if display_message is not None
                                    and (cid, mid) == priority_pair
                                    else None
                                )
                            )
                        ),
                    )
                except TelegramError:
                    ok = False
                if not ok:
                    if (cid, mid) not in _KEYBOARD_DEFERRED:
                        return  # Preserve bounded transport retries and confirmed-prefix behavior.
                    complete = False
            if before == campaign_counters[campaign_id]:
                if complete:
                    _DIRTY_CAMPAIGNS.discard(campaign_id)
                    _CAMPAIGN_KEYBOARD_RETRY_AT.pop(campaign_id, None)
                else:
                    deadlines = [
                        _KEYBOARD_DEFERRED[pair]["until"]
                        for pair in targets
                        if pair in _KEYBOARD_DEFERRED
                    ]
                    _CAMPAIGN_KEYBOARD_RETRY_AT[campaign_id] = (
                        min(deadlines) if deadlines else _KEYBOARD_NOW() + 60
                    )
                return


# =============================
# Preview & publishing
# =============================
async def send_preview(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    sess: Session,
    *,
    hide_links: bool,
):
    query = update.callback_query
    user_id = query.from_user.id
    caption = sess.text
    if not (str(caption or "").strip() or sess.media_list or sess.single_attachment):
        await query.message.reply_text("لا يوجد محتوى للمعاينة.")
        return

    action_kb = InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🚀 نشر الآن", callback_data="publish")],
            [InlineKeyboardButton("❌ إلغاء", callback_data="cancel")],
        ]
    )

    if not getattr(sess, "chosen_chats", None):
        settings = get_settings(user_id)
        candidates = (
            set(getattr(sess, "allowed_chats", set()))
            if getattr(sess, "is_temp_granted", False)
            else set(await list_authorized_chats(context, user_id))
        )
        active_ids = [
            cid for cid in sorted(candidates)
            if cid not in settings.get("disabled_chats", set())
            and user_id not in group_permissions.get(cid, {}).get("blocked_admins", set())
        ]
        sess.stage = "choosing_chats"
        sess.pending_destination_preview = True
        await context.bot.send_message(
            chat_id=user_id,
            text="\u26a0\ufe0f \u064a\u062c\u0628 \u0627\u062e\u062a\u064a\u0627\u0631 \u0648\u062c\u0647\u0629 \u0642\u0628\u0644 \u0627\u0644\u0646\u0634\u0631.",
        )
        prompt = (
            "\u0627\u062e\u062a\u0631 \u0627\u0644\u0648\u062c\u0647\u0627\u062a \u0644\u0645\u062a\u0627\u0628\u0639\u0629 \u0645\u0639\u0627\u064a\u0646\u0629 \u0627\u0644\u0646\u0634\u0631:"
            if active_ids
            else "\u0644\u0627 \u062a\u0648\u062c\u062f \u0648\u062c\u0647\u0627\u062a \u0645\u0635\u0631\u0651\u062d\u0629 \u0645\u062a\u0627\u062d\u0629 \u062d\u0627\u0644\u064a\u064b\u0627."
        )
        await push_panel(
            context,
            user_id,
            sess,
            prompt,
            reply_markup=(
                build_chats_keyboard(active_ids, sess.chosen_chats, settings, 0)
                if active_ids
                else None
            ),
        )
        sess.picker_msg_id = sess.panel_msg_id if active_ids else None
        save_state()
        return

    status_block = build_status_block(
        sess,
        allow_schedule=_feature_allowed(user_id, "scheduling_enabled"),
        user_id=user_id,
    )

    # مرفق منفرد
    if getattr(sess, "single_attachment", None):
        a_type, file_id, a_caption = sess.single_attachment
        c = caption or a_caption
        c = hidden_links_or_plain(c, hide_links)
        if a_type == "document":
            await context.bot.send_document(
                chat_id=user_id,
                document=file_id,
                caption=c,
                parse_mode=("HTML" if hide_links else None),
            )
        elif a_type == "audio":
            await context.bot.send_audio(
                chat_id=user_id,
                audio=file_id,
                caption=c,
                parse_mode=("HTML" if hide_links else None),
            )
        elif a_type == "voice":
            await context.bot.send_voice(
                chat_id=user_id,
                voice=file_id,
                caption=c,
                parse_mode=("HTML" if hide_links else None),
            )
        if not sess.media_list:
            m = await context.bot.send_message(
                chat_id=user_id, text=status_block, reply_markup=action_kb
            )
            sess.preview_action_msg_id = m.message_id
            save_state()
            return

        caption = None

    # ألبوم/وسائط متعددة أو مفردة
    if getattr(sess, "media_list", None):
        if len(sess.media_list) > 1:
            media_group = []
            for idx, (t, fid, cap) in enumerate(sess.media_list):
                c = (caption or cap) if idx == 0 else (cap or None)
                c = hidden_links_or_plain(c, hide_links) if c else None
                if t == "photo":
                    media_group.append(
                        InputMediaPhoto(
                            media=fid,
                            caption=c,
                            parse_mode=("HTML" if hide_links else None),
                        )
                    )
                else:
                    media_group.append(
                        InputMediaVideo(
                            media=fid,
                            caption=c,
                            parse_mode=("HTML" if hide_links else None),
                        )
                    )
            await context.bot.send_media_group(chat_id=user_id, media=media_group)
        else:
            t, fid, cap = sess.media_list[0]
            c = caption or cap
            c = hidden_links_or_plain(c, hide_links)
            if t == "photo":
                await context.bot.send_photo(
                    chat_id=user_id,
                    photo=fid,
                    caption=c,
                    parse_mode=("HTML" if hide_links else None),
                )
            else:
                await context.bot.send_video(
                    chat_id=user_id,
                    video=fid,
                    caption=c,
                    parse_mode=("HTML" if hide_links else None),
                )
        m = await context.bot.send_message(
            chat_id=user_id, text=status_block, reply_markup=action_kb
        )
        sess.preview_action_msg_id = m.message_id
        save_state()
        return

    # نص فقط
    if getattr(sess, "text", None):
        await context.bot.send_message(
            chat_id=user_id,
            text=hidden_links_or_plain(sess.text, hide_links),
            parse_mode=("HTML" if hide_links else None),
        )
        m = await context.bot.send_message(
            chat_id=user_id, text=status_block, reply_markup=action_kb
        )
        sess.preview_action_msg_id = m.message_id
        save_state()
        return

    await query.message.reply_text("لا يوجد محتوى للمعاينة.")


async def send_post_one_chat(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    sess: Session,
    *,
    is_rebroadcast: bool,
    hide_links: bool,
    reaction_prompt: str,
    publisher_id=None,
) -> Optional[int]:
    first_message_id: Optional[int] = None
    first_message = None
    caption = sess.text

    async def send_content(method, **kwargs):
        nonlocal first_message_id, first_message

        def guard():
            if publisher_id is not None and _publishing_restriction(
                publisher_id, sess if not is_rebroadcast else None, chat_id
            ):
                raise BadRequest("Publishing permission changed before delivery")

        result = await _send_with_retry(method, guard=guard, **kwargs)
        messages = result if isinstance(result, (list, tuple)) else [result]
        for message in messages:
            if message is not None:
                first_message_id = first_message_id or message.message_id
                if first_message is None:
                    first_message = message
                if not hasattr(sess, "_delivery_incomplete_chats"):
                    sess._delivery_incomplete_chats = set()
                sess._delivery_incomplete_chats.add(chat_id)
                _record_campaign_message(sess, chat_id, message.message_id)
        return result

    # --- مرفق مفرد ---
    if sess.single_attachment:
        a_type, file_id, a_caption = sess.single_attachment
        c = caption or a_caption
        c = hidden_links_or_plain(c, hide_links)
        if a_type == "document":
            m = await send_content(
                context.bot.send_document,
                chat_id=chat_id,
                document=file_id,
                caption=c,
                parse_mode=("HTML" if hide_links else None),
            )
        elif a_type == "audio":
            m = await send_content(
                context.bot.send_audio,
                chat_id=chat_id,
                audio=file_id,
                caption=c,
                parse_mode=("HTML" if hide_links else None),
            )
        elif a_type == "voice":
            m = await send_content(
                context.bot.send_voice,
                chat_id=chat_id,
                voice=file_id,
                caption=c,
                parse_mode=("HTML" if hide_links else None),
            )
        else:
            m = None
        if m:
            first_message_id = m.message_id
        caption = None

    # --- وسائط متعددة ---
    if sess.media_list:
        if len(sess.media_list) > 1:
            media_group = []
            for idx, (t, fid, cap) in enumerate(sess.media_list):
                c = (caption or cap) if idx == 0 else (cap or None)
                c = hidden_links_or_plain(c, hide_links) if c else None
                if t == "photo":
                    media_group.append(
                        InputMediaPhoto(
                            media=fid,
                            caption=c,
                            parse_mode=("HTML" if hide_links else None),
                        )
                    )
                else:
                    media_group.append(
                        InputMediaVideo(
                            media=fid,
                            caption=c,
                            parse_mode=("HTML" if hide_links else None),
                        )
                    )
            msgs = await send_content(
                context.bot.send_media_group, chat_id=chat_id, media=media_group
            )
            first_message_id = first_message_id or (
                msgs[0].message_id if msgs else None
            )
            caption = None
        else:
            t, fid, cap = sess.media_list[0]
            c = caption or cap
            c = hidden_links_or_plain(c, hide_links)
            if t == "photo":
                m = await send_content(
                    context.bot.send_photo,
                    chat_id=chat_id,
                    photo=fid,
                    caption=c,
                    parse_mode=("HTML" if hide_links else None),
                )
            else:
                m = await send_content(
                    context.bot.send_video,
                    chat_id=chat_id,
                    video=fid,
                    caption=c,
                    parse_mode=("HTML" if hide_links else None),
                )
            first_message_id = first_message_id or (m.message_id if m else None)
            caption = None

    # --- نص فقط ---
    if caption:
        m = await send_content(
            context.bot.send_message,
            chat_id=chat_id,
            text=hidden_links_or_plain(caption, hide_links),
            parse_mode=("HTML" if hide_links else None),
        )
        first_message_id = first_message_id or m.message_id

    if not first_message_id:
        return None

    # Persist one reversible source body for each published campaign post.
    if (
        sess.campaign_id is not None
        and getattr(sess, "use_reactions", True)
        and global_settings.get("reactions_feature_enabled", True)
        and first_message is not None
    ):
        campaign_record = campaign_counters.get(sess.campaign_id)
        if campaign_record is not None and _store_campaign_poll_source(
            campaign_record, chat_id, first_message_id, first_message
        ):
            save_state()

    # توحيد رسالة الأساس للأزرار ضمن الحملة
    base_id_for_buttons = first_message_id
    if sess.campaign_id:
        key = (sess.campaign_id, chat_id)
        if key not in campaign_base_msg:
            campaign_base_msg[key] = first_message_id
            try:
                save_state()
            except Exception:
                pass
        base_id_for_buttons = campaign_base_msg[key]

    # --- التفاعلات ---
    # احترم التعطيل المركزي + تفعيل الجلسة
    if not global_settings.get("reactions_feature_enabled", True) or (
        publisher_id is not None
        and (
            not _feature_allowed(publisher_id, "reactions_feature_enabled")
            or not _feature_allowed(publisher_id, "custom_polls_enabled" if getattr(sess, "poll", None) else "binary_reactions_enabled")
            or not get_settings(publisher_id).get("default_reactions_enabled", True)
        )
    ):
        return first_message_id
    if not getattr(sess, "use_reactions", True):
        return first_message_id

    # عدّادات على مستوى الرسالة/الحملة
    if sess.campaign_id is not None:
        cc = campaign_counters.get(sess.campaign_id)
        if cc is None:
            logger.error("Campaign %s has no stored vote aggregate", sess.campaign_id)
            return first_message_id
    else:
        rec = reactions_counters.setdefault(
            (chat_id, base_id_for_buttons), {"like": 0, "dislike": 0, "voters": {}}
        )

    # تثبيت/استرجاع نمط الإيموجي
    try:
        style = getattr(sess, "reactions_style", None)
        if sess.campaign_id is not None:
            if style is None:
                style = campaign_styles.get(sess.campaign_id, "thumbs")
            campaign_styles[sess.campaign_id] = style
        else:
            if style is None:
                style = reaction_style_by_message.get(
                    (chat_id, base_id_for_buttons), "thumbs"
                )
            reaction_style_by_message[(chat_id, base_id_for_buttons)] = style
        save_state()
    except Exception:
        style = "thumbs"

    if sess.campaign_id is None and sess.poll is not None:
        rec.setdefault("poll", copy.deepcopy(sess.poll))
    # Voting controls stay attached to the publication itself.
    # Do not create a separate prompt message: the sole voting keyboard belongs
    # directly on the original publication (including repeats and schedules).
    attach_to_base = True

    if attach_to_base:
        try:
            await _edit_voting_keyboard(
                context.bot,
                chat_id,
                first_message_id,
                lambda: _voting_keyboard(
                    chat_id, base_id_for_buttons, sess.campaign_id
                ),
                content_factory=(
                    lambda: _poll_total_edit(
                        first_message,
                        campaign_counters[sess.campaign_id]
                        if sess.campaign_id is not None
                        else reactions_counters[(chat_id, base_id_for_buttons)],
                    )
                    if first_message is not None
                    else None
                ),
            )
        except TelegramError:
            logger.warning("Post sent but base keyboard update failed for %s", chat_id)
    return first_message_id


async def _send_with_retry(method, *args, guard=None, **kwargs):
    if guard is not None:
        guard()
    try:
        return await method(*args, **kwargs)
    except RetryAfter as exc:
        delay = exc.retry_after
        if isinstance(delay, timedelta):
            delay = delay.total_seconds()
        await asyncio.sleep(float(delay))
        if guard is not None:
            guard()
        return await method(*args, **kwargs)


async def _safe_send_one(
    context,
    cid,
    sess,
    *,
    is_rebroadcast,
    hide_links,
    reaction_prompt,
    sem,
    publisher_id=None,
):
    async with sem:
        try:
            result = await asyncio.wait_for(
                send_post_one_chat(
                    context,
                    cid,
                    sess,
                    is_rebroadcast=is_rebroadcast,
                    hide_links=hide_links,
                    reaction_prompt=reaction_prompt,
                    publisher_id=publisher_id,
                ),
                timeout=PER_CHAT_TIMEOUT,
            )
            getattr(sess, "_delivery_incomplete_chats", set()).discard(cid)
            return result
        except (TelegramError, asyncio.TimeoutError) as exc:
            # PTB BadRequest inherits NetworkError, but is a definite API rejection.
            if (
                isinstance(exc, (NetworkError, asyncio.TimeoutError))
                and not isinstance(exc, BadRequest)
            ) or cid in getattr(sess, "_delivery_incomplete_chats", set()):
                sess._publication_uncertain = True
            logger.warning(
                "\u0641\u0634\u0644 \u0625\u0631\u0633\u0627\u0644 \u0627\u0644\u0646\u0634\u0631 | \u0627\u0644\u0645\u062c\u0645\u0648\u0639\u0629=%s | \u0627\u0644\u0633\u0628\u0628=%s",
                cid,
                api_failure(exc),
            )
            return None
        except Exception:
            sess._publication_uncertain = True
            logger.error("Post delivery failed/uncertain for %s", cid)
            return None


async def publish_to_chats(
    context: ContextTypes.DEFAULT_TYPE,
    user_id: int,
    sess: Session,
    *,
    is_rebroadcast: bool,
    hide_links: bool,
):
    publish_started = time.perf_counter()
    sess._published_chat_ids = []
    sess._delivery_incomplete_chats = set()
    sess._publication_uncertain = False
    restriction = _publishing_restriction(user_id, sess if not is_rebroadcast else None)
    if restriction:
        return 0, [restriction]
    if global_settings.get("maintenance_mode", False):
        try:
            await context.bot.send_message(
                chat_id=user_id, text="🛠️ نظام النشر تحت الصيانة والتحديث حاليًا."
            )
        except Exception:
            pass
        return 0, ["الصيانة مفعلة"]

    s = get_settings(user_id)
    disabled = s.setdefault("disabled_chats", set())
    is_global_admin = _is_bot_owner(user_id)
    target_chats = [
        cid for cid in list(getattr(sess, "chosen_chats", []))
        if is_global_admin or cid not in disabled
    ]

    # فلترة بحسب صلاحية النشر (أدمن أو تصريح) + استبعاد المحظورين
    if not is_rebroadcast:
        checked = []
        skip_msgs = []
        for cid in target_chats:
            if is_global_admin:
                checked.append(cid)
                continue
            # محظور؟
            blocked = group_permissions.setdefault(cid, {}).setdefault(
                "blocked_admins", set()
            )
            if user_id in blocked:
                title = known_chats.get(cid, {}).get("title", str(cid))
                skip_msgs.append(f"🚫 محظور عليك النشر في: {title}")
                continue
            # أدمن أو تصريح؟
            try:
                member = await context.bot.get_chat_member(cid, user_id)
                is_admin = member.status in ("administrator", "creator")
            except Exception:
                is_admin = False
            allowed_by_grant = globals().get("_grant_active_for", lambda a, b: False)(
                user_id, cid
            )
            if is_admin or allowed_by_grant or cid in await _executive_publish_scope(context.bot, user_id):
                checked.append(cid)
            else:
                title = known_chats.get(cid, {}).get("title", str(cid))
                skip_msgs.append(f"⚠️ لست مشرفًا/مصرّحًا في: {title}")
        target_chats = checked
    else:
        skip_msgs = []
        permitted = []
        for cid in target_chats:
            if is_global_admin:
                permitted.append(cid)
                continue
            if user_id in group_permissions.get(cid, {}).get("blocked_admins", set()):
                skip_msgs.append(
                    f"🚫 محظور عليك النشر في: {known_chats.get(cid, {}).get('title', cid)}"
                )
            else:
                permitted.append(cid)
        target_chats = permitted

    # أرسل بالتوازي
    sem = asyncio.Semaphore(max(1, MAX_CONCURRENCY))
    tasks = [
        _safe_send_one(
            context,
            cid,
            sess,
            is_rebroadcast=is_rebroadcast,
            hide_links=hide_links,
            # ✅ خذ نص الدعوة من global_settings مع ديفولت جديد
            reaction_prompt=global_settings.get(
                "reaction_prompt_text",
                "✍️ *شَارِكْنَا رَأْيَكَ عَبْرَ التَّفَاعُل أَدْنَاهُ* 👇",
            ),
            sem=sem,
            publisher_id=user_id,
        )
        for cid in target_chats
    ]

    results = await asyncio.gather(*tasks, return_exceptions=False)

    sent_count = 0
    errors: List[str] = []
    for cid, mid in zip(target_chats, results):
        if mid:
            if (
                (not is_rebroadcast)
                and _feature_allowed(user_id, "pin_feature_enabled")
                and getattr(sess, "pin_enabled", True)
            ):
                try:
                    await context.bot.pin_chat_message(
                        chat_id=cid, message_id=mid, disable_notification=False
                    )
                except Exception:
                    pass
            sess._published_chat_ids.append(cid)
            sent_count += 1
        else:
            errors.append(
                f"تعذّر الإرسال إلى {known_chats.get(cid, {}).get('title', cid)}"
            )

    if sess.campaign_id is not None:
        await _sync_campaign_keyboards(context, sess.campaign_id)
    # أضِف الرسائل التي تم تخطيها (محظور/ليس أدمن)
    errors.extend(skip_msgs)

    save_state()
    logger.info(
        "\u0646\u0647\u0627\u064a\u0629 \u0627\u0644\u0646\u0634\u0631 | \u0627\u0644\u0645\u0631\u0633\u0644=%s | \u0627\u0644\u0648\u062c\u0647\u0627\u062a=%s | \u0627\u0644\u0646\u0627\u062c\u062d=%s | \u0627\u0644\u0645\u062a\u0639\u0630\u0631=%s | \u0627\u0644\u0645\u062f\u0629_ms=%.1f",
        user_id,
        len(target_chats),
        sent_count,
        len(errors),
        (time.perf_counter() - publish_started) * 1000,
    )
    return sent_count, errors


# =============================
# Rebroadcast scheduling
# =============================
async def rebroadcast_job(ctx: ContextTypes.DEFAULT_TYPE):
    if (
        _release_locked()
        or global_settings.get("maintenance_mode", False)
        or not _feature_allowed(ctx.job.data.get("owner_id"), "scheduling_enabled")
        or not _feature_allowed(ctx.job.data.get("owner_id"), "publishing_enabled")
    ):
        return
    name = ctx.job.name
    rec = active_rebroadcasts.get(name)
    if (
        rec is None
        or rec.get("in_flight")
        or rec.get("recovery_issue")
        or _REBROADCAST_JOBS.get(name) is not ctx.job
        or ctx.job.data is not rec["payload"]
    ):
        return
    data = rec["payload"]
    if int(data.get("left", 0)) <= 0:
        return
    _REBROADCAST_JOBS.pop(name, None)
    rec["in_flight"] = True
    _RUNNING_REBROADCASTS.add(name)
    rec["last_started_at"] = time.time()
    if not save_state(sync=True):
        rec["in_flight"] = False
        _RUNNING_REBROADCASTS.discard(name)
        logger.error(
            "Republication not sent: failed to persist delivery marker for %s", name
        )
        return

    if not await _confirm_remote_state(ctx.bot):
        rec["in_flight"] = False
        rec["recovery_issue"] = "remote_intent_unconfirmed"
        _RUNNING_REBROADCASTS.discard(name)
        save_state(sync=True)
        return

    owner_id = data["owner_id"]
    tmp = Session(
        text=data.get("text"),
        media_list=data.get("media_list", []),
        single_attachment=data.get("single_attachment"),
        use_reactions=data.get("use_reactions", True),
        chosen_chats=set(data.get("chosen_chats", [])),
        campaign_id=data.get("campaign_id"),
        schedule_active=False,
    )
    if tmp.campaign_id in campaign_styles:
        tmp.reactions_style = campaign_styles[tmp.campaign_id]
    try:
        result = await publish_to_chats(
            ctx,
            owner_id,
            tmp,
            is_rebroadcast=True,
            hide_links=get_settings(owner_id).get("hide_links_default", False),
        )
        if tmp.campaign_id is not None:
            await _sync_campaign_keyboards(ctx, tmp.campaign_id)
        total, left = int(data.get("total", 0)), int(data["left"])
        done = total - left + 1
        sent_count, delivery_errors = (
            result if isinstance(result, tuple) and len(result) == 2 else (0, [])
        )
        if not sent_count or delivery_errors:
            try:
                await ctx.bot.send_message(
                    chat_id=owner_id,
                    text=f"⚠️ محاولة الإعادة {done}/{total}: تم التسليم في {sent_count} وجهة. راجع الوجهات والأذونات عند وجود تعذر.",
                )
            except TelegramError:
                pass
        await send_stats_to_admin(ctx, owner_id, tmp.campaign_id)
    except asyncio.CancelledError:
        _RUNNING_REBROADCASTS.discard(name)
        # The durable in-flight marker prevents replaying an uncertain delivery.
        raise
    except Exception:
        logger.exception("Republication attempt failed for %s", name)

    data["left"] -= 1
    rec["in_flight"] = False
    _RUNNING_REBROADCASTS.discard(name)
    # Retain scheduled cadence. If the service was offline for multiple slots,
    # execute one overdue run, then wait an interval; never burst catch-up posts.
    next_deadline = _schedule_timestamp(rec["next_run_at"]) + rec["interval"]
    rec["next_run_at"] = (
        next_deadline if next_deadline > time.time() else time.time() + rec["interval"]
    )
    if active_rebroadcasts.get(name) is not rec:
        # An explicit stop while sending must not resurrect this campaign.
        save_state(sync=True)
        return
    if data["left"] <= 0:
        active_rebroadcasts.pop(name, None)
    if not save_state(sync=True):
        # Disk still contains an in-flight marker. Hold rather than replay.
        if data["left"] > 0:
            rec["recovery_issue"] = "completion_not_persisted"
        logger.error("Schedule completion could not be persisted for %s", name)
        return
    if not await _confirm_remote_state(ctx.bot):
        logger.error("Schedule completion awaits remote confirmation for %s", name)
        return
    if data["left"] > 0:
        _install_rebroadcast_job(ctx, name, rec)


def _schedule_timestamp(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        result = value.timestamp()
    elif isinstance(value, str):
        result = _schedule_timestamp(
            datetime.fromisoformat(value.replace("Z", "+00:00"))
        )
    else:
        result = float(value)
    if not math.isfinite(result):
        raise ValueError("Invalid schedule deadline")
    return result


def _install_rebroadcast_job(app_or_ctx, name, rec):
    """Install exactly one job from its persisted deadline, never a fresh interval."""
    jq = getattr(app_or_ctx, "job_queue", None)
    if jq is None and hasattr(app_or_ctx, "application"):
        jq = app_or_ctx.application.job_queue
    if jq is None:
        raise RuntimeError(
            "Install python-telegram-bot[job-queue]; no alternate scheduler is used"
        )
    existing = list(jq.get_jobs_by_name(name))
    if (
        _release_locked()
        or global_settings.get("maintenance_mode", False)
        or not _feature_allowed(rec["payload"].get("owner_id"), "scheduling_enabled")
        or not _feature_allowed(rec["payload"].get("owner_id"), "publishing_enabled")
    ):
        for job in existing:
            job.schedule_removal()
        _REBROADCAST_JOBS.pop(name, None)
        return False
    if rec.get("in_flight") and name in _RUNNING_REBROADCASTS:
        return True
    if rec.get("in_flight"):
        rec["recovery_issue"] = "interrupted_delivery"
    elif "next_run_at" not in rec:
        rec["recovery_issue"] = "missing_deadline"
    elif int(rec["payload"].get("left", 0)) <= 0:
        rec["recovery_issue"] = "no_remaining_runs"
    else:
        # Only transient recovery annotations generated here may be cleared.
        if rec.get("recovery_issue") in ("missing_deadline", "no_remaining_runs"):
            rec.pop("recovery_issue", None)
    if rec.get("recovery_issue"):
        for job in existing:
            job.schedule_removal()
        _REBROADCAST_JOBS.pop(name, None)
        logger.warning(
            "schedule_held_for_recovery name=%s reason=%s", name, rec["recovery_issue"]
        )
        return False
    deadline = _schedule_timestamp(rec["next_run_at"])
    current = _REBROADCAST_JOBS.get(name)
    if len(existing) == 1 and existing[0] is current:
        return True
    for job in existing:
        job.schedule_removal()
    job = jq.run_once(
        rebroadcast_job,
        when=max(0.1, deadline - time.time()),
        data=rec["payload"],
        name=name,
        job_kwargs={"misfire_grace_time": None},
    )
    _REBROADCAST_JOBS[name] = job
    return True


def _restore_rebroadcasts(app_or_ctx):
    for name, rec in list(active_rebroadcasts.items()):
        _install_rebroadcast_job(app_or_ctx, name, rec)


async def _archive_approved_legacy_rebroadcast(bot):
    """One exact owner-approved expired job; never select a candidate by inference."""
    name = os.getenv("ARCHIVE_EXPIRED_REBROADCAST_ID", "").strip()
    if not name:
        return True
    if not re.fullmatch(r"rebroadcast_\d+_\d+", name):
        logger.error("legacy_archive_rejected reason=invalid_exact_name")
        return False
    if not TELEGRAM_REMOTE_PERSISTENCE:
        logger.error("legacy_archive_rejected reason=remote_persistence_required")
        return False
    archive = _PERSIST_EXTRAS.get("archived_rebroadcasts", {})
    if not isinstance(archive, dict):
        logger.error("legacy_archive_rejected reason=existing_archive_invalid")
        return False
    if name in archive:
        return await _confirm_remote_state(
            bot
        )  # Already applied; never touch a later job.
    record = active_rebroadcasts.get(name)
    if (
        not isinstance(record, dict)
        or "next_run_at" in record
        or record.get("in_flight")
        or name in _RUNNING_REBROADCASTS
        or application.job_queue.get_jobs_by_name(name)
        or record.get("recovery_issue") not in (None, "missing_deadline")
    ):
        logger.error(
            "legacy_archive_rejected name=%s reason=not_matching_held_legacy_job", name
        )
        return False
    had_archive = "archived_rebroadcasts" in _PERSIST_EXTRAS
    archive[name] = {
        "record": _walk_to_jsonable(copy.deepcopy(record)),
        "status": "expired_archived",
        "reason": "owner_approved_expired_missing_deadline",
        "archived_at": datetime.now(timezone.utc).isoformat(),
    }
    _PERSIST_EXTRAS["archived_rebroadcasts"] = archive
    active_rebroadcasts.pop(name)
    if not save_state(sync=True):
        active_rebroadcasts[name] = record
        archive.pop(name)
        if not had_archive:
            _PERSIST_EXTRAS.pop("archived_rebroadcasts", None)
        return False
    _REBROADCAST_JOBS.pop(name, None)
    confirmed = await _confirm_remote_state(bot)
    logger.info("legacy_schedule_archived name=%s remote_confirmed=%s", name, confirmed)
    return confirmed


def _stop_rebroadcast(app_or_ctx, name):
    jq = getattr(app_or_ctx, "job_queue", None)
    if jq is None and hasattr(app_or_ctx, "application"):
        jq = app_or_ctx.application.job_queue
    record = active_rebroadcasts.pop(name, None)
    removed = record is not None
    if jq is not None:
        for job in jq.get_jobs_by_name(name):
            job.schedule_removal()
            removed = True
    _REBROADCAST_JOBS.pop(name, None)
    if removed and not save_state(sync=True):
        if record is not None:
            record["recovery_issue"] = "stop_not_persisted"
            active_rebroadcasts[name] = record
        raise RuntimeError("Schedule stop could not be durably saved")
    return removed


async def schedule_rebroadcast(
    app_or_ctx,
    user_id: int,
    sess: Session,
    interval_seconds: int = 7200,
    total_times: int = 12,
):
    name = f"rebroadcast_{user_id}_{sess.campaign_id}"
    _remember_campaign_access(
        sess.campaign_id, user_id, getattr(sess, "granted_by", None)
    )
    if name in active_rebroadcasts:
        # A double click / repeated registration cannot reset left or the clock.
        if not await _confirm_remote_state(
            getattr(app_or_ctx, "bot", None) or app_or_ctx.application.bot
        ):
            raise RuntimeError(
                "Existing schedule not remotely confirmed; not reinstalled"
            )
        _install_rebroadcast_job(app_or_ctx, name, active_rebroadcasts[name])
        return
    if not _feature_allowed(user_id, "scheduling_enabled") or not _feature_allowed(user_id, "publishing_enabled"):
        raise RuntimeError("Scheduling permission is disabled for this publisher")
    interval_seconds, total_times = int(interval_seconds), int(total_times)
    if interval_seconds <= 0 or total_times <= 0:
        return
    payload = {
        "text": sess.text,
        "media_list": copy.deepcopy(sess.media_list),
        "single_attachment": sess.single_attachment,
        "use_reactions": sess.use_reactions,
        "chosen_chats": list(sess.chosen_chats),
        "owner_id": user_id,
        "campaign_id": sess.campaign_id,
        "total": total_times,
        "left": total_times,
    }
    rec = {
        "interval": interval_seconds,
        "payload": payload,
        "next_run_at": time.time() + interval_seconds,
    }
    active_rebroadcasts[name] = rec
    if not save_state(sync=True):
        active_rebroadcasts.pop(name, None)
        raise RuntimeError("Could not persist republication schedule")
    bot = getattr(app_or_ctx, "bot", None)
    if bot is None and hasattr(app_or_ctx, "application"):
        bot = app_or_ctx.application.bot
    if not await _confirm_remote_state(bot):
        raise RuntimeError(
            "Republication schedule not remotely confirmed; retained locally"
        )
    _install_rebroadcast_job(app_or_ctx, name, rec)


async def send_stats_to_admin(
    app_or_ctx,
    owner_id: int,
    campaign_id: Optional[int],
    publisher_id: Optional[int] = None,
):
    """
    يرسل ملخص الإحصاءات بعد كل إعادة بث إلى:
    - مالك الحملة (owner_id) دائماً.
    - المنفّذ الفعلي للنشر (publisher_id) إذا كان مختلفاً عن المالك.
    لا يوجّه الإشعار لأي مشرفين آخرين أو لجميع حاملي التصاريح المؤقتة.
    """
    try:
        # احصل على bot من السياق أو التطبيق
        bot = getattr(app_or_ctx, "bot", None)
        if bot is None and hasattr(app_or_ctx, "application"):
            bot = app_or_ctx.application.bot
        if bot is None:
            return

        # لا يوجد حملة؟ أرسل تنبيهًا خفيفًا
        if not campaign_id:
            try:
                await bot.send_message(
                    chat_id=owner_id, text="📊 لا توجد حملة مرتبطة لعرض الإحصاءات."
                )
            except Exception:
                pass
            return

        # إجماليات الحملة
        cc = campaign_counters.get(campaign_id) or {}
        tot_like = int(cc.get("like", 0))
        tot_dislike = int(cc.get("dislike", 0))
        voters_count = len(cc.get("voters", {}) or {})

        # ===== تفصيل كل وجهة (per_chat_lines) =====
        per_chat_lines = []

        # المصدر الأساسي: campaign_base_msg (يدعم المفاتيح tuple و"camp|chat" و"camp::chat")
        used_cids = set()
        for k, bm in list(campaign_base_msg.items()):
            cid = None
            try:
                if isinstance(k, tuple) and len(k) >= 2 and int(k[0]) == campaign_id:
                    cid = int(k[1])
                elif isinstance(k, str):
                    ks = k.strip()
                    if "|" in ks:
                        a, b = ks.split("|", 1)
                        if a.strip().isdigit() and int(a) == campaign_id:
                            cid = int(b.strip())  # ← لا نحذف السالب
                    elif "::" in ks:
                        a, b = ks.split("::", 1)
                        if a.strip().isdigit() and int(a) == campaign_id:
                            cid = int(b.strip())  # ← لا نحذف السالب
            except Exception:
                cid = None

            if cid is None or cid in used_cids:
                continue
            used_cids.add(cid)

            base_mid = campaign_base_msg.get((campaign_id, cid))
            if base_mid is None:
                base_mid = campaign_base_msg.get(
                    f"{campaign_id}|{cid}"
                ) or campaign_base_msg.get(f"{campaign_id}::{cid}")

            rec = (
                reactions_counters.get((cid, base_mid), {})
                if base_mid is not None
                else {}
            )
            like = int(rec.get("like", 0))
            dislike = int(rec.get("dislike", 0))
            title = known_chats.get(cid, {}).get("title", str(cid))
            per_chat_lines.append(
                f"• {title} — "
                + (
                    _poll_statistics(rec, cc)
                    if cc.get("poll")
                    else f"👍 {like} | 👎 {dislike}"
                )
            )

        # fallback: campaign_messages إن لم نجد شيئًا
        if not per_chat_lines:
            pairs = campaign_messages.get(campaign_id, []) or []
            seen = set()
            for cid, _mid in pairs:
                if cid in seen:
                    continue
                seen.add(cid)
                base_mid = campaign_base_msg.get((campaign_id, cid))
                if base_mid is None:
                    base_mid = campaign_base_msg.get(
                        f"{campaign_id}|{cid}"
                    ) or campaign_base_msg.get(f"{campaign_id}::{cid}")
                rec = (
                    reactions_counters.get((cid, base_mid), {})
                    if base_mid is not None
                    else {}
                )
                like = int(rec.get("like", 0))
                dislike = int(rec.get("dislike", 0))
                title = known_chats.get(cid, {}).get("title", str(cid))
                per_chat_lines.append(
                    f"• {title} — "
                    + (
                        _poll_statistics(rec, cc)
                        if cc.get("poll")
                        else f"👍 {like} | 👎 {dislike}"
                    )
                )

        # نص الملخص
        text = (
            f"📊 إحصاءات المنشورات #{campaign_id}\n"
            f"——————————————\n"
            + (
                (_poll_statistics(cc, cc) + "\n")
                if cc.get("poll")
                else f"👍 الإجمالي: {tot_like}\n👎 الإجمالي: {tot_dislike}\n"
            )
            + f"👥 المصوّتون الفريدون: {voters_count}\n"
        )
        if per_chat_lines:
            text += "\n" + "\n".join(per_chat_lines)
        elif (tot_like + tot_dislike) == 0:
            text += "\n(لا توجد تفاعلات حتى الآن)"
        else:
            text += "\n(لا توجد رسائل مسجّلة لعرض التفصيل لكل وجهة حتى الآن)"

        schedule_lines = _campaign_schedule_lines(campaign_id)
        if schedule_lines:
            text += "\n\n" + "\n".join(schedule_lines)
        # أزرار سريعة
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        "📊 عرض التقييم", callback_data=f"show_stats:{campaign_id}"
                    )
                ],
                [
                    InlineKeyboardButton(
                        "⏹️ إيقاف الإعادة",
                        callback_data=f"stop_rebroadcast:{owner_id}:{campaign_id}",
                    )
                ],
            ]
        )

        # المستلمون: المالك دائمًا + المنفّذ (إن كان مختلفًا)
        recipients = {int(owner_id)}
        if publisher_id is not None:
            try:
                pid = int(publisher_id)
                if pid != int(owner_id):
                    recipients.add(pid)
            except Exception:
                pass

        # الإرسال
        for rid in list(recipients):
            try:
                await bot.send_message(chat_id=rid, text=text, reply_markup=kb)
            except Exception:
                pass

    except Exception:
        # لا تعطل الجدولة إن فشل الإرسال
        try:
            logger.exception("send_stats_to_admin failed")
        except Exception:
            pass


# =============================
# Stats & control buttons
# =============================
async def handle_campaign_buttons(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data

    if data.startswith("show_stats:"):
        # استخراج campaign_id
        try:
            campaign_id = int(data.split(":", 1)[1])
        except Exception:
            try:
                await query.answer("خطأ في المعرف.", show_alert=True)
            except Exception:
                pass
            return

        if not _can_manage_campaign(
            query.from_user.id, campaign_id
        ) and not await _can_use_admin_panel(context.bot, query.from_user.id):
            await query.answer("🔒 لا تملك صلاحية إدارة هذا المنشور.", show_alert=True)
            return
        # إجماليات الحملة (حتى لو ما فيه رسائل pairs)
        cc = campaign_counters.get(campaign_id) or {}
        tot_like = int(cc.get("like", 0))
        tot_dislike = int(cc.get("dislike", 0))
        voters_count = len(cc.get("voters", {}) or {})

        # قراءة رسائل الحملة (إن وُجدت) وتجهيز التفصيل لكل وجهة
        pairs = campaign_messages.get(campaign_id, []) or []
        per_chat_lines = []
        if pairs:
            seen = set()
            for cid, _mid in pairs:
                if cid in seen:
                    continue
                seen.add(cid)
                base_mid = campaign_base_msg.get((campaign_id, cid))
                rec = (
                    reactions_counters.get((cid, base_mid), {})
                    if base_mid is not None
                    else {}
                )
                title = known_chats.get(cid, {}).get("title", str(cid))
                per_chat_lines.append(
                    f"• {title} — "
                    + (
                        _poll_statistics(rec, cc)
                        if cc.get("poll")
                        else f"👍 {int(rec.get('like', 0))} | 👎 {int(rec.get('dislike', 0))}"
                    )
                )

        # نص نظيف بأسطر حقيقية
        text = (
            f"📊 إحصاءات المنشورات #{campaign_id}\n"
            f"——————————————\n"
            + (
                (_poll_statistics(cc, cc) + "\n")
                if cc.get("poll")
                else f"👍 الإجمالي: {tot_like}\n👎 الإجمالي: {tot_dislike}\n"
            )
            + f"👥 المصوّتون الفريدون: {voters_count}\n"
        )
        if per_chat_lines:
            text += "\n" + "\n".join(per_chat_lines)
        elif (tot_like + tot_dislike) == 0:
            # لا تفصيل ولا تفاعلات إجمالية
            text += "\n(لا توجد تفاعلات حتى الآن)"
        else:
            # يوجد إجمالي لكن لا توجد رسائل مسجّلة لتفصيل الوجهات
            text += "\n(لا توجد رسائل مسجّلة لعرض التفصيل لكل وجهة حتى الآن)"

        schedule_lines = _campaign_schedule_lines(campaign_id)
        if schedule_lines:
            text += "\n\n" + "\n".join(schedule_lines)
        try:
            await query.message.reply_text(text)
        except Exception:
            pass
        try:
            await query.answer()
        except Exception:
            pass
        return

    if data.startswith("stop_rebroadcast:"):
        try:
            _, user_id, campaign_id = data.split(":", 2)
            user_id = int(user_id)
            campaign_id = int(campaign_id)
        except Exception:
            try:
                await query.answer("خطأ في المعرف.", show_alert=True)
            except Exception:
                pass
            return

        if not _can_manage_campaign(
            query.from_user.id, campaign_id
        ) and not await _can_use_admin_panel(context.bot, query.from_user.id):
            await query.answer("🔒 لا تملك صلاحية إيقاف هذا المنشور.", show_alert=True)
            return
        if _release_locked():
            await query.answer("⏸️ الحالة مقفلة للتحويل الآمن.", show_alert=True)
            return
        name = f"rebroadcast_{user_id}_{campaign_id}"
        if _stop_rebroadcast(context, name):
            save_state(sync=True)
            if not await _confirm_remote_state(context.bot):
                await query.message.reply_text(
                    "⚠️ الإيقاف فعال محلياً، لكن حفظه في مجموعة النسخ لم يتأكد."
                )
                return
            try:
                await query.message.reply_text("⏹️ تم إيقاف إعادة البث لهذا المنشور.")
            except TelegramError:
                pass
        else:
            try:
                await query.message.reply_text("لا توجد إعادة بث نشطة لهذا المنشور.")
            except Exception:
                pass

        try:
            await query.answer()
        except Exception:
            pass
        return


# =============================
# Optional admin commands (register/mychats/panel/ping)
# Implementations kept minimal to preserve behavior; feel free to expand as per your original.
# =============================
async def cmd_register(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _release_locked():
        return
    chat = update.effective_chat
    if chat.type not in (ChatType.GROUP, ChatType.SUPERGROUP, ChatType.CHANNEL):
        await update.effective_message.reply_text(
            "استخدم هذا الأمر داخل المجموعة/القناة لتسجيلها."
        )
        return

    meta = known_chats.setdefault(
        chat.id,
        {
            "title": chat.title or str(chat.id),
            "type": "channel" if chat.type == ChatType.CHANNEL else "group",
        },
    )
    admins = known_chats_admins.setdefault(chat.id, {})
    try:
        members = await context.bot.get_chat_administrators(chat.id)
        for m in members:
            admins[m.user.id] = m.user.full_name
    except Exception:
        pass

    save_state()
    try:
        typ_ar = "قناة" if meta["type"] == "channel" else "مجموعة"
        await update.effective_message.reply_text(
            f"✅ تم تسجيل هذه الوجهة:\n• الاسم: {meta['title']}\n• ID: `{chat.id}`\n• النوع: {typ_ar}",
            parse_mode=ParseMode.MARKDOWN,
        )
    except Exception:
        await update.effective_message.reply_text("✅ تم تسجيل هذه الوجهة في النظام.")


async def cmd_mychats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _release_locked():
        return
    chat = update.effective_chat
    user = update.effective_user

    # داخل مجموعة/قناة: أعرض الـID لهذه الوجهة مباشرة + تلميح للخاص
    if chat.type in (ChatType.GROUP, ChatType.SUPERGROUP, ChatType.CHANNEL):
        title = chat.title or str(chat.id)
        typ = "قناة" if chat.type == ChatType.CHANNEL else "مجموعة"
        try:
            await update.effective_message.reply_text(
                f"ℹ️ هذه {typ}:\n• العنوان: {title}\n• ID: `{chat.id}`\n\n"
                "لرؤية كل وجهاتك كمشرف مع الأرقام: أرسل /mychats في الخاص.",
                parse_mode=ParseMode.MARKDOWN,
            )
        except Exception:
            pass
        return

    # في الخاص: اعرض كل الوجهات التي تملك صلاحية مشرف عليها
    if user is None:
        return
    user_id = user.id
    admin_chat_ids = await list_authorized_chats(context, user_id)
    if not admin_chat_ids:
        msg = (
            "لا أجد أي وجهات مسجّلة لك كمشرف.\n"
            "• أضِف البوت كمشرف في المجموعة/القناة.\n"
            "• نفّذ الأمر /register داخل كل مجموعة/قناة مرة واحدة.\n"
            "• ثم أعد إرسال /mychats هنا."
        )
        try:
            await update.effective_message.reply_text(msg)
        except Exception:
            pass
        return

    # تنسيق أنيق: اسم + ID لكل وجهة
    lines = ["*وجهاتك (اسم + ID):*"]
    for i, cid in enumerate(sorted(admin_chat_ids), 1):
        meta = known_chats.get(cid, {})
        title = meta.get("title", str(cid))
        typ = meta.get("type", "group")
        emoji = "📢" if typ == "channel" else "👥"
        lines.append(f"{i}. {emoji} {title}\n   ID: `{cid}`")

    text = "\n".join(lines)
    try:
        await update.effective_message.reply_text(text, parse_mode=ParseMode.MARKDOWN)
    except Exception:
        # في حال مشاكل Markdown
        await update.effective_message.reply_text(
            "\n".join(line.replace("`", "") for line in lines)
        )


# =============================
# Webhook helpers & routes (single copy)
# =============================
# ===== Helper: رابط الويبهوك =====
def build_webhook_url() -> Optional[str]:
    if not BASE_URL:
        return None
    return f"{BASE_URL.rstrip('/')}/webhook/{WEBHOOK_SECRET}"


# ===== تشغيل تلقائي عند الإقلاع + تسخين =====
# ===== تشغيل تلقائي عند الإقلاع + تسخين (نسخة تفويض) =====
async def _auto_setup_and_warmup():
    """
    سابقًا كانت تضبط الويبهوك مباشرة.
    الآن نفوّض الضبط إلى _ensure_webhook لتجنب التكرار وفقدان التحديثات.
    """
    try:
        # اضبط الويبهوك بدون إسقاط التحديثات
        ok = await _ensure_webhook(force=False)
        if not ok:
            _background_task(_retry_webhook_soon(), service=True)
    except Exception:
        logger.exception("AUTO-WEBHOOK: ensure failed")

    # تسخين سريع للخدمة (كما كان)
    try:
        import aiohttp

        health = f"{(BASE_URL or '').rstrip('/')}/health"
        async with aiohttp.ClientSession() as s:
            await s.get(health, timeout=5)
        logger.info("WARMUP: ok")
    except Exception:
        pass


# ===== مراقب دوري للويبهوك (كل 5 دقائق) — يفوّض للensure =====
async def _webhook_watchdog():
    """
    بدل set_webhook المباشر، نفوّض دائمًا إلى _ensure_webhook()
    لتوحيد السلوك ومنع التكرار.
    """
    while True:
        try:
            ok = await _ensure_webhook(force=False)
            if not ok:
                logger.warning("WATCHDOG: ensure returned False; retrying soon")
        except Exception as e:
            logger.warning("WATCHDOG: ensure failed: %s", e)
        await asyncio.sleep(300)  # 5 دقائق


# ===== /setup-webhook اليدوي — يستخدم ensure الموحد =====
@app.get("/setup-webhook")
async def setup_webhook(request: Request):
    # حماية المفتاح
    key = request.query_params.get("key")
    if key != SETUP_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")

    force = request.query_params.get("force") == "1"

    # نفوّض كل المنطق لـ _ensure_webhook لضمان عدم إسقاط التحديثات
    try:
        ok = await _ensure_webhook(force=force)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"ensure failed: {e}")

    # أعِد معلومات الويبهوك الحالية للمتابعة/التحقق
    try:
        info = await application.bot.get_webhook_info()
        current = {
            "url": getattr(info, "url", ""),
            "pending": getattr(info, "pending_update_count", 0),
            "last_error": getattr(info, "last_error_message", None),
            "ip_address": getattr(info, "ip_address", None),
        }
    except Exception:
        current = {}

    return {"ok": bool(ok), "current": current}


@app.get("/unset-webhook")
async def unset_webhook(request: Request):
    key = request.query_params.get("key")
    if key != SETUP_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")
    ok = await application.bot.delete_webhook(drop_pending_updates=False)
    logger.info("Manual delete_webhook -> %s", ok)
    return {"ok": ok}


@app.api_route("/", methods=["GET", "HEAD"])
async def root():
    return {"status": "ok", "service": "puok-bot"}


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/uptime")
async def uptime():
    return {"ok": True, "ts": datetime.now(timezone.utc).isoformat()}


@app.post("/webhook/{secret}")
async def webhook_handler(secret: str, request: Request):
    received_at = time.perf_counter()
    header = getattr(request, "headers", {}).get("X-Telegram-Bot-Api-Secret-Token", "")
    if not secrets.compare_digest(secret, WEBHOOK_SECRET) or not secrets.compare_digest(
        header, WEBHOOK_HEADER_SECRET
    ):
        raise HTTPException(status_code=401, detail="Unauthorized")
    if not _STARTED:
        raise HTTPException(status_code=503, detail="State recovery is not complete")
    try:
        data = await request.json()
        if not isinstance(data, dict) or not isinstance(data.get("update_id"), int):
            raise ValueError("Invalid update envelope")
        update = Update.de_json(data, application.bot)
    except (TypeError, ValueError, KeyError):
        raise HTTPException(status_code=400, detail="Invalid update")
    # Use the Application's managed queue/processor, rather than untracked
    # concurrent process_update tasks that bypass sequential update processing.
    # Do not acknowledge an update we cannot admit. Telegram can retry a
    # non-successful delivery; previously the unbounded RAM queue could grow.
    try:
        application.update_queue.put_nowait(update)
    except asyncio.QueueFull:
        logger.warning("webhook_backpressure depth=%s result=retry_requested", application.update_queue.qsize())
        raise HTTPException(status_code=503, detail="Update queue at capacity")
    protection.received_update(update, received_at)
    message, chat = update.effective_message, update.effective_chat
    if message and chat and chat.type in ("group", "supergroup"):
        command_text = getattr(message, "text", "") or ""
        if command_text.startswith("/"):
            command = command_text.split(maxsplit=1)[0].split("@", 1)[0][:32]
            logger.info(
                "\u0627\u0633\u062a\u0642\u0628\u0627\u0644 \u0623\u0645\u0631 | \u0627\u0644\u0623\u0645\u0631=%s | \u0627\u0644\u0645\u062c\u0645\u0648\u0639\u0629=%s | \u0631\u0633\u0627\u0644\u0629=%s",
                command,
                chat.id,
                message.message_id,
            )
        else:
            logger.debug(
                "webhook_group_update chat=%s mid=%s kind=%s",
                chat.id,
                message.message_id,
                "edited" if getattr(message, "edit_date", None) else "message",
            )
    elif message and (getattr(message, "text", "") or "").startswith("/"):
        command = message.text.split(maxsplit=1)[0].split("@", 1)[0][:32]
        logger.info(
            "\u0627\u0633\u062a\u0642\u0628\u0627\u0644 \u0623\u0645\u0631 \u062e\u0627\u0635 | \u0627\u0644\u0623\u0645\u0631=%s",
            command,
        )
    return {"ok": True}


# ========= Chat member tracking & control-panel button handlers (definitions come BEFORE registration) =========


async def handle_chat_member_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _release_locked():
        return
    try:
        member_update = update.chat_member or update.my_chat_member
        chat = member_update.chat
        _ = known_chats.setdefault(
            chat.id,
            {
                "title": chat.title or str(chat.id),
                "type": "group" if chat.type != ChatType.CHANNEL else "channel",
            },
        )
        await _refresh_chat_admins(context, chat.id)
    except Exception:
        pass
    save_state()


async def handle_my_member_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Bot joins are registered as MONITOR, never as destructive ENFORCE.
    await handle_chat_member_update(update, context)
    change = getattr(update, "my_chat_member", None)
    chat = getattr(change, "chat", None)
    member = getattr(change, "new_chat_member", None)
    status = getattr(member, "status", None)
    if chat and chat.type in (ChatType.GROUP, ChatType.SUPERGROUP) and not _release_locked():
        known_chats.setdefault(chat.id, {"title": chat.title or str(chat.id), "type": "group"})["ok_bot_present"] = status in ("member", "administrator")
        protection.console.dirty = True
        save_state()
    if (
        chat
        and chat.type in (ChatType.GROUP, ChatType.SUPERGROUP)
        and status in ("member", "administrator")
    ):
        if not protection.onboard_chat(chat.id):
            logger.info("protection_onboarding unchanged chat=%s", chat.id)


# ========= Auto-register chats on any group/channel message =========
async def _refresh_chat_admins(context: ContextTypes.DEFAULT_TYPE, chat_id: int):
    try:
        members = await asyncio.wait_for(context.bot.get_chat_administrators(chat_id), timeout=4)
        known_chats_admins[chat_id] = {m.user.id: m.user.full_name for m in members}
    except (TelegramError, asyncio.TimeoutError):
        logger.warning("Could not refresh admins for %s", chat_id)


async def auto_register_chat(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _release_locked():
        return
    msg = update.effective_message
    chat = update.effective_chat
    if not msg or not chat:
        return
    if chat.type not in (ChatType.GROUP, ChatType.SUPERGROUP, ChatType.CHANNEL):
        return

    # خزّن الميتاداتا الأساسية (العنوان + النوع)
    meta = known_chats.get(chat.id)
    changed = False
    if meta is None:
        meta = {
            "title": chat.title or str(chat.id),
            "type": "channel" if chat.type == ChatType.CHANNEL else "group",
        }
        known_chats[chat.id] = meta
        changed = True
    # لو تغيّر العنوان لاحقًا، حدّثه
    if chat.title and meta.get("title") != chat.title:
        meta["title"] = chat.title
        changed = True

    # لا تستعلم عن قائمة المدراء أو تحفظ الحالة لكل رسالة عادية.
    # تحديثات العضوية تعيد مزامنتها، وأول رسالة بعد الإقلاع تملأ الذاكرة عند الحاجة.
    refreshed = globals().setdefault("_AUTO_REGISTERED_ADMIN_CHATS", set())
    if chat.id not in refreshed:
        refreshed.add(chat.id)
        await _refresh_chat_admins(context, chat.id)
        changed = True

    if changed:
        save_state()


# --- لوحات فرعية ---


def permissions_root_keyboard(user_id=None) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            *([[InlineKeyboardButton("إدارة المشرفين", callback_data="protect:access:list:0")]] if _is_bot_owner(user_id) else []),
            [
                InlineKeyboardButton(
                    "👑 الملاك العامون", callback_data="perm:list:owners:0"
                )
            ],
            [
                InlineKeyboardButton(
                    "👥 مشرفو المجموعات حسب الوجهة",
                    callback_data="perm:list:destinations:0",
                )
            ],
            [
                InlineKeyboardButton(
                    "⏳ التصاريح المؤقتة الفعالة", callback_data="perm:list:grants:0"
                )
            ],
            [
                InlineKeyboardButton(
                    "🔒 المستخدمون ذوو القيود الصريحة",
                    callback_data="perm:list:restricted:0",
                )
            ],
            [
                InlineKeyboardButton(
                    "🔎 بحث بالاسم المعروف أو المعرّف", callback_data="perm:search"
                )
            ],
            [InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")],
        ]
    )


def _permissions_user_names(known_user=None):
    """Known identity labels only; never enumerate members or voter ledgers."""
    names = {}
    for uid, settings in admin_settings.items():
        for key in ("full_name", "name", "username"):
            name = settings.get(key)
            if isinstance(name, str) and name.strip():
                names[uid] = name.strip()
                break
    for admins in known_chats_admins.values():
        for uid, name in admins.items():
            if isinstance(name, str) and name.strip():
                names.setdefault(uid, name.strip())
    if known_user is not None:
        name = getattr(known_user, "full_name", None) or getattr(
            known_user, "first_name", None
        )
        if isinstance(name, str) and name.strip():
            names[known_user.id] = name.strip()
    return names


def _permissions_user_label(uid, names):
    name = re.sub(r"\s+", " ", _OWNER_IDENTITIES.get(uid, ("", ""))[0] or names.get(uid, "مستخدم غير معروف"))[:40]
    if _is_bot_owner(uid):
        return f"{name} — {_owner_display_role(uid)}"
    return f"{name} — {uid}"


def _permissions_page(
    entries, page, route, render, *, back="panel:permissions", footer=None
):
    """Build buttons for ten entries only, regardless of the cached list size."""
    pages = max(1, (len(entries) + 9) // 10)
    page = min(max(0, int(page)), pages - 1)
    rows = [render(entry) for entry in entries[page * 10 : (page + 1) * 10]]
    navigation = []
    if page:
        navigation.append(
            InlineKeyboardButton("◀️ السابق", callback_data=f"{route}:{page - 1}")
        )
    if page + 1 < pages:
        navigation.append(
            InlineKeyboardButton("التالي ▶️", callback_data=f"{route}:{page + 1}")
        )
    if navigation:
        rows.append(navigation)
    if footer:
        rows.append(footer)
    rows.append([InlineKeyboardButton("⬅️ رجوع", callback_data=back)])
    return InlineKeyboardMarkup(
        rows
    ), f"الصفحة {page + 1}/{pages} • {len(entries)} نتيجة"


def _permissions_category(category, page, known_user=None):
    titles = {
        "owners": "👑 الملاك العامون",
        "destinations": "👥 الوجهات ومشرفوها",
        "grants": "⏳ التصاريح المؤقتة الفعالة",
        "restricted": "🔒 القيود الصريحة",
    }
    if category not in titles:
        raise ValueError("Unknown permission category")
    names = {} if category == "destinations" else _permissions_user_names(known_user)
    if category == "owners":
        entries = sorted(BOT_OWNER_IDS)
    elif category == "destinations":
        entries = sorted(set(known_chats) | set(known_chats_admins))
    elif category == "grants":
        entries = sorted(uid for uid in temp_grants if _user_has_active_grant(uid))
    else:
        fields = (
            "publishing_enabled",
            "tools_enabled",
            "reactions_feature_enabled",
            "pin_feature_enabled",
            "scheduling_enabled",
        )
        restricted = {
            uid
            for uid, settings in admin_settings.items()
            if any(settings.get(key) is False for key in fields)
            or settings.get("disabled_chats")
            or (
                settings.get("permissions_mode") == "whitelist"
                and uid not in settings.get("whitelist", set())
            )
        }
        for permissions in group_permissions.values():
            restricted.update(permissions.get("blocked_admins", set()))
        entries = sorted(restricted)

    def render(uid):
        if category == "destinations":
            title = str(known_chats.get(uid, {}).get("title", "وجهة"))[:40]
            return [
                InlineKeyboardButton(
                    f"{title} — {uid}", callback_data=f"perm:chat:{uid}"
                )
            ]
        label = _permissions_user_label(uid, names)
        if category == "grants":
            cid = temp_grants[uid].get("chat_id")
            label += f" • {str(known_chats.get(cid, {}).get('title', cid))[:20]}"
        if category == "owners":
            return [InlineKeyboardButton(label, url=f"tg://user?id={uid}")]
        return [InlineKeyboardButton(label, callback_data=f"perm:user:{uid}")]

    keyboard, caption = _permissions_page(
        entries, page, f"perm:list:{category}", render
    )
    return f"{titles[category]}\n{caption}", keyboard


def _permissions_admin_page(chat_id, admins, page):
    blocked = group_permissions.get(chat_id, {}).get("blocked_admins", set())

    def render(admin):
        uid = admin["id"]
        label = _permissions_user_label(uid, {uid: admin["name"]})
        return [
            InlineKeyboardButton(
                f"{'🚫' if uid in blocked else '✅'} {label}",
                callback_data=f"perm:toggle:{chat_id}:{uid}",
            ),
            InlineKeyboardButton("⚙️ أدوات", callback_data=f"perm:user:{uid}"),
        ]

    return _permissions_page(
        admins,
        page,
        f"perm:chat:{chat_id}",
        render,
        back="perm:list:destinations:0",
        footer=[
            InlineKeyboardButton("💾 حفظ الإعداد", callback_data=f"perm:save:{chat_id}")
        ],
    )


def _permissions_search_page(text, page, known_user=None, *, feature_code=None):
    names = _permissions_user_names(known_user)
    term = text.strip().removeprefix("name:").strip()
    if not term or len(term) > 128:
        raise ValueError("Enter a known name or positive Telegram user ID")
    if term.isascii() and term.isdecimal():
        uid = int(term)
        if not 0 < uid < 2**63:
            raise ValueError("Invalid Telegram user ID")
        entries = [uid]
    else:
        if term.startswith("-") and term[1:].isdecimal():
            raise ValueError("A destination ID is not a user ID")
        if not term.lstrip("@").strip():
            raise ValueError("Enter a nonempty name")
        entries = sorted(
            uid
            for uid, name in names.items()
            if term.casefold().lstrip("@") in name.casefold().lstrip("@")
        )
    keyboard, caption = _permissions_page(
        entries,
        page,
        f"panel:pub:xp:{feature_code}" if feature_code in _PUBLISHING_FEATURES else "perm:search_page",
        lambda uid: [
            InlineKeyboardButton(
                _permissions_user_label(uid, names), callback_data=f"panel:pub:u:{feature_code}:{uid}" if feature_code in _PUBLISHING_FEATURES else f"perm:user:{uid}"
            )
        ],
        back=f"panel:pub:x:{feature_code}:0" if feature_code in _PUBLISHING_FEATURES else "panel:permissions",
    )
    return f"🔎 نتائج البحث\n{caption}\nالعرض والبحث لا يمنحان أي صلاحيات.", keyboard


async def _permissions_search_input(update, context):
    if not context.user_data.get("permission_search_pending"):
        return False
    if update.effective_chat.type != ChatType.PRIVATE:
        return False
    if not await _can_use_admin_panel(context.bot, update.effective_user.id):
        context.user_data.pop("permission_search_pending", None)
        await update.effective_message.reply_text("🔒 البحث الإداري متاح للملاك فقط.")
        return True
    text = update.effective_message.text
    if not isinstance(text, str):
        await update.effective_message.reply_text("أرسل الاسم المعروف أو المعرّف كنص.")
        return True
    try:
        caption, keyboard = _permissions_search_page(text, 0, update.effective_user,
            feature_code=context.user_data.get("publishing_feature_search"))
    except ValueError:
        await update.effective_message.reply_text(
            "أرسل اسماً معروفاً أو معرّف مستخدم موجباً صالحاً (128 حرفاً كحد أقصى)."
        )
        return True
    context.user_data["permission_search_query"] = text.strip()
    context.user_data.pop("permission_search_pending", None)
    sent = await update.effective_message.reply_text(caption, reply_markup=keyboard)
    _ACTIVE_ADMIN_UI[update.effective_user.id] = (update.effective_chat.id, sent.message_id)
    return True


# --- مساعدات إدارة الوجهات/المشرفين (مطابقة للمنطق القديم) ---
async def _executive_publish_scope(bot, uid):
    # Permanent publishing permission follows the explicitly granted central scope.
    # Destination blocks and global publishing controls still apply.
    if _is_bot_owner(uid):
        return set()
    return await protection.console.central_scope(bot, uid)


async def list_authorized_chats(
    context: ContextTypes.DEFAULT_TYPE, user_id: int
) -> List[int]:
    if _is_bot_owner(user_id):
        return sorted(
            {
                int(str(cid))
                for cid in set(known_chats) | set(known_chats_admins)
                if str(cid).lstrip("-").isdigit()
            }
        )
    admin_chats: List[int] = [cid for cid in await _executive_publish_scope(context.bot, user_id) if user_id not in group_permissions.get(cid, {}).get("blocked_admins", set())]
    for cid in set(known_chats) | set(known_chats_admins):
        try:
            member = await context.bot.get_chat_member(cid, user_id)
            if member.status in ("administrator", "creator"):
                known_chats_admins.setdefault(cid, {})[user_id] = member.user.full_name
                # استبعد المحظورين لهذه الوجهة
                blocked = group_permissions.setdefault(cid, {}).setdefault(
                    "blocked_admins", set()
                )
                if user_id in blocked:
                    continue
                admin_chats.append(cid)
            else:
                known_chats_admins.get(cid, {}).pop(user_id, None)
                known_chats_admins.get(cid, {}).pop(str(user_id), None)
        except Exception:
            continue
    admin_chats = sorted(
        {int(str(c)) for c in admin_chats if str(c).lstrip("-").isdigit()}
    )
    return admin_chats


async def refresh_admins_for_chat(context: ContextTypes.DEFAULT_TYPE, chat_id: int):
    admins: Dict[int, str] = {}
    try:
        members = await context.bot.get_chat_administrators(chat_id=chat_id)
        for m in members:
            if m.user and not m.user.is_bot:
                admins[m.user.id] = m.user.full_name
    except TelegramError:
        admins = dict(known_chats_admins.get(chat_id, {}))
    known_chats_admins[chat_id] = admins
    return [
        {"id": uid, "name": name}
        for uid, name in sorted(admins.items(), key=lambda x: x[1])
    ]


# --------------- المعالج المركزي لأزرار اللوحة ---------------
def _admin_schedule_keyboard():
    enabled = global_settings.get("scheduling_enabled", True)
    locked = global_settings.get("schedule_locked", False)
    interval = global_settings.get("rebroadcast_interval_seconds", 7200)
    total = global_settings.get("rebroadcast_total", 4)
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "⏹️ إيقاف الإعادة" if enabled else "▶️ تشغيل الإعادة",
                    callback_data="panel:sched_toggle",
                )
            ],
            [
                InlineKeyboardButton(
                    "🔓 إلغاء القفل المركزي" if locked else "🔒 قفل الإعداد مركزيًا",
                    callback_data="panel:sched_lock",
                )
            ],
            [
                InlineKeyboardButton(
                    f"{'✅ ' if interval == seconds else ''}{seconds // 3600}س",
                    callback_data=f"panel:sched_int:{seconds}",
                )
                for seconds in (7200, 14400, 21600, 43200)
            ],
            [
                InlineKeyboardButton(
                    f"{'✅ ' if total == count else ''}{count}×",
                    callback_data=f"panel:sched_count:{count}",
                )
                for count in (0, 2, 4, 8, 12)
            ],
            [
                InlineKeyboardButton(
                    "🟥 إيقاف الإعادات الجارية", callback_data="panel:sched_stop_menu"
                )
            ],
            [InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")],
        ]
    )


def panel_main_keyboard(user_id=None) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton(label, callback_data=route)] for label, route in (
        ("📣 النشر", "panel:publishing"),
        ("🛡️ الحماية والمراقبة", "protect:home"),
        ("🧩 الإدارة", "panel:administration"),
        *(([("📨 إدارة طلبات الدعم التقني والاعتراض", "oks:home")] if user_id is not None and _support_allowed(user_id) else [])),
        ("🧰 الصيانة", "panel:service"),
        ("🚪 خروج", "panel:exit"),
    )])


def _service_keyboard():
    rows = [("💾 نسخ احتياطي الآن", "panel:backup")]
    if not _TRANSFER_PREPARING:
        rows.append(("▶️ استئناف التشغيل" if _release_locked() else "🔒 القفل قبل التحديث",
                     "panel:release_resume_confirm" if _release_locked() else "panel:release_prepare_confirm"))
    if not _release_locked():
        rows.append(("⚙️ وضع الصيانة", "panel:maintenance"))
    rows.append(("🏠 الرئيسية", "panel:back"))
    return InlineKeyboardMarkup([[InlineKeyboardButton(label, callback_data=route)] for label, route in rows])


async def cmd_panel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not await _can_use_admin_panel(
        context.bot, update.effective_user.id, enter=True
    ):
        if update.effective_chat.type == ChatType.PRIVATE:
            await update.effective_message.reply_text(_ADMIN_DENIED)
        elif update.effective_user:
            try:
                await context.bot.send_message(
                    chat_id=update.effective_user.id, text=_ADMIN_DENIED
                )
            except TelegramError:
                pass
        return
    chat = update.effective_chat
    if chat.type != ChatType.PRIVATE:
        try:
            await update.message.reply_text("افتح لوحة التحكّم في الخاص.")
        except Exception:
            pass
        return
    await _refresh_owner_identities(context.bot)
    panel_state[chat.id] = PANEL_MAIN
    try:
        old = _ACTIVE_ADMIN_UI.get(update.effective_user.id)
        sent = await context.bot.send_message(
            chat_id=chat.id,
            text=OK_IDENTITY + "\n" + "🛠️ لوحة التحكّم الرئيسية",
            reply_markup=panel_main_keyboard(update.effective_user.id),
        )
        _ACTIVE_ADMIN_UI[update.effective_user.id] = (chat.id, sent.message_id)
        if old:
            try:
                await context.bot.delete_message(chat_id=old[0], message_id=old[1])
            except Exception:
                try:
                    await context.bot.edit_message_reply_markup(
                        chat_id=old[0], message_id=old[1], reply_markup=None
                    )
                except Exception:
                    pass
    except Exception:
        pass


def _admin_navigation_parent(route):
    """Read-only navigation: never changes protection, publishing or state."""
    parts = str(route or "").split(":")
    if len(parts) < 2:
        return None
    family, action = parts[:2]
    if family == "panel":
        if action in ("backup", "maintenance", "maint_toggle", "release_prepare", "release_resume", "release_prepare_confirm", "release_resume_confirm"):
            return "panel:service"
        if action in ("permissions", "access", "stats") and len(parts) == 2:
            return "panel:administration"
        if action == "publishing":
            return "panel:back"
        if action in ("destinations", "schedule", "reactions", "pin"):
            return "panel:publishing"
        if action == "pub":
            return "panel:publishing" if len(parts) < 3 or parts[2] == "home" else "panel:pub:home"
        if action in ("back", "exit"):
            return None
        if action == "sched_stop_menu" or action == "sched_stop":
            return "panel:schedule"
        if action == "stats":
            if len(parts) > 3 and parts[2] in ("camp", "list_camps"):
                return f"panel:stats:chat:{parts[3]}" if parts[2] == "list_camps" else "panel:stats"
            return "panel:stats" if len(parts) > 2 else "panel:back"
        if action == "access" and len(parts) > 2:
            return "panel:access"
        return "panel:back"
    if family == "perm":
        return "panel:permissions"
    if family == "report":
        return "panel:back" if action == "home" else "report:home"
    if family != "protect":
        return None
    if action == "home":
        return None
    if action == "access":
        return "protect:access:list:0" if len(parts) > 2 and parts[2] != "list" else "protect:home"
    if action in ("group",):
        return "protect:groups:0"
    if action in ("settings", "accounts", "log", "metrics", "help", "review", "models") and len(parts) > 2:
        return f"protect:group:{parts[2]}"
    if action == "case" and len(parts) > 5:
        return f"protect:cases:{parts[3]}:{parts[4]}:{parts[5]}"
    if action == "cases":
        return f"protect:group:{parts[4]}" if len(parts) > 4 and parts[4] not in ("0", "") else "protect:home"
    if action in ("entry", "rules", "rule", "knowledge"):
        if action == "entry" and len(parts) > 4:
            return f"protect:knowledge:{parts[4]}"
        if action == "rule":
            return "protect:rules:0"
        return "protect:settingshub" if action == "knowledge" else "protect:knowledge:0"
    if action in ("central", "central_groups", "central_exclude", "central_cross_confirm") or action.startswith("central_"):
        return "protect:settingshub" if action == "central" else "protect:central:0"
    if action.startswith("daily") or action in ("reporthub", "export", "live"):
        return "protect:home" if action == "reporthub" else "protect:reporthub"
    if action in ("public", "managers"):
        return "protect:settingshub"
    if action in ("groups", "restricted", "settingshub"):
        return "protect:home"
    return "protect:home"


def _admin_navigation_markup(route, markup, uid):
    """Supply missing Back/Home controls without replacing existing buttons."""
    if not isinstance(markup, InlineKeyboardMarkup):
        return markup
    route = str(route or "")
    if not route.startswith(("panel:", "protect:", "report:", "perm:")) or route in ("panel:back", "panel:exit"):
        return markup
    parent = _admin_navigation_parent(route)
    rows, seen_navigation = [], set()
    for row in markup.inline_keyboard:
        buttons = []
        for button in row:
            if (route.split(":")[1] in ("destinations", "schedule", "reactions", "pin")
                    and button.callback_data == "panel:back"
                    and any(word in button.text for word in ("رجوع", "عودة"))):
                button = InlineKeyboardButton(button.text, callback_data=parent)
            if not (_is_bot_owner(uid)) and (button.callback_data or "").startswith(("panel:", "perm:")):
                continue
            navigation = any(word in button.text for word in ("رجوع", "عودة", "الرئيسية"))
            if navigation and button.callback_data in seen_navigation:
                continue
            if navigation:
                seen_navigation.add(button.callback_data)
            buttons.append(button)
        if buttons:
            rows.append(buttons)
    destinations = {button.callback_data for row in rows for button in row if button.callback_data}
    has_back = any("رجوع" in button.text or "عودة" in button.text for row in rows for button in row)
    has_home = any("الرئيسية" in button.text for row in rows for button in row)
    if uid is not None and not (_is_bot_owner(uid)):
        parent = "protect:home" if route.startswith("protect:") and route != "protect:home" else None
    if parent and not has_back and parent != route and parent not in destinations:
        rows.append([InlineKeyboardButton("◀️ رجوع", callback_data=parent)])
    # The main admin panel is access-controlled; group moderators must never
    # receive a misleading navigation shortcut to a panel they cannot enter.
    if uid is not None and (_is_bot_owner(uid)) and not has_home and "panel:back" not in destinations and route.startswith(("panel:", "perm:")) and route != "panel:back":
        rows.append([InlineKeyboardButton("🏠 الرئيسية", callback_data="panel:back")])
    close_route = "protect:close_ui" if route.startswith("protect:") or (route.startswith("report:") and not _is_bot_owner(uid)) else "panel:exit"
    if not any(b.callback_data == close_route for row in rows for b in row):
        rows.append([InlineKeyboardButton("❌ إغلاق", callback_data=close_route)])
    return InlineKeyboardMarkup(rows)


async def _panel_replace(query, text: str, *, reply_markup=None, parse_mode=None):
    """Render one stable operational workspace for security/admin menus.

    A click on the pinned/photo dashboard must never be rejected merely because
    a text workspace is already active.  Reuse that workspace atomically with
    final text + keyboard; otherwise create the final message directly (no
    placeholder that makes buttons appear on a second click).
    """
    uid = getattr(getattr(query, "from_user", None), "id", None)
    current = (query.message.chat_id, query.message.message_id)
    active = _ACTIVE_ADMIN_UI.get(uid) if uid is not None else None
    panel_mid = protection.console.panels().get(str(uid), {}).get("message_id") if uid is not None else None

    plain_brand = "🛡️ OK | مركز إدارة النشر وحماية المحتوى"
    if text.startswith(OK_IDENTITY):
        text = plain_brand + text[len(OK_IDENTITY):]
    elif not text.startswith(plain_brand) and not re.match(r"^(?:<b>)?[🛡️🚨]+\s*OK\s*\|", text):
        text = plain_brand + "\n━━━━━━━━━━━━\n" + text
    reply_markup = _admin_navigation_markup(getattr(query, "data", ""), reply_markup, uid)

    # Canonical security-card clicks are always authoritative. If a workspace
    # already exists, update it directly rather than rejecting the first click.
    if uid is not None and panel_mid is not None and str(current[1]) == str(panel_mid):
        if active and active != current and active[0] == uid:
            try:
                bot = query.get_bot()
                await bot.edit_message_text(chat_id=active[0], message_id=active[1], text=text,
                                            reply_markup=reply_markup, parse_mode=parse_mode)
                _ACTIVE_ADMIN_UI[uid] = active
                protection.console.panels().setdefault(str(uid), {})["workspace_id"] = active[1]
                return True
            except Exception as exc:
                if "not modified" in str(exc).lower():
                    try:
                        await query.get_bot().edit_message_reply_markup(chat_id=active[0], message_id=active[1],
                                                                       reply_markup=reply_markup)
                    except Exception:
                        pass
                    return True
                # Stale/deleted workspace: forget it and create a fresh final one.
                _ACTIVE_ADMIN_UI.pop(uid, None)
                protection.console.panels().setdefault(str(uid), {}).pop("workspace_id", None)
        try:
            sent = await query.message.reply_text(text, reply_markup=reply_markup, parse_mode=parse_mode)
        except Exception as exc:
            logger.warning("admin_panel_send_failed error=%s", type(exc).__name__)
            return False
        _ACTIVE_ADMIN_UI[uid] = (sent.chat_id, sent.message_id)
        protection.console.panels().setdefault(str(uid), {})["workspace_id"] = sent.message_id
        return True

    # A callback from an older text workspace may update the current active
    # workspace only when it is itself active. Old interfaces are retired.
    if active and active != current:
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return False

    try:
        await query.edit_message_text(text, reply_markup=reply_markup, parse_mode=parse_mode)
        if uid is not None:
            _ACTIVE_ADMIN_UI[uid] = current
        return True
    except Exception as exc:
        if "not modified" in str(exc).lower():
            try:
                await query.edit_message_reply_markup(reply_markup=reply_markup)
            except Exception:
                pass
            if uid is not None:
                _ACTIVE_ADMIN_UI[uid] = current
            return True
    try:
        sent = await query.message.reply_text(text, reply_markup=reply_markup, parse_mode=parse_mode)
    except Exception as exc:
        logger.warning("admin_panel_send_failed error=%s", type(exc).__name__)
        return False
    if uid is not None:
        _ACTIVE_ADMIN_UI[uid] = (sent.chat_id, sent.message_id)
        protection.console.panels().setdefault(str(uid), {})["workspace_id"] = sent.message_id
    return True


async def handle_control_buttons(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = "panel:backup" if query.data == "panel:backup_now" else query.data
    if query.message.chat_id != query.from_user.id or not await _can_use_admin_panel(context.bot, query.from_user.id):
        await query.answer(_ADMIN_DENIED, show_alert=True)
        return
    active = _ACTIVE_ADMIN_UI.get(query.from_user.id)
    if active and active != (query.message.chat_id, query.message.message_id):
        try:
            await query.answer("هذه الواجهة قديمة؛ استخدم أحدث قائمة.", show_alert=True)
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return
    if data.startswith("panel:access") and (
        not _is_bot_owner(query.from_user.id)
        or query.message.chat_id != query.from_user.id
    ):
        await query.answer(_ADMIN_DENIED, show_alert=True)
        return
    if _release_locked() and data not in (
        "panel:service",
        "panel:release_resume_confirm",
        "panel:backup",
        "panel:release_prepare",
        "panel:release_resume",
        "panel:back",
        "panel:exit",
    ):
        await query.answer(
            "⏸️ الحالة مقفلة للتحويل الآمن. استأنف التشغيل أولًا.", show_alert=True
        )
        return

    # أجب فورًا لتجنّب أخطاء "too old/invalid"
    try:
        await query.answer()
    except BadRequest as e:
        msg = str(e).lower()
        if "too old" in msg or "invalid" in msg:
            return
        raise
    except Exception:
        pass

    user_id = query.from_user.id
    s = (
        admin_settings.get(user_id, {})
        if data.startswith("perm:") or data == "panel:permissions"
        else get_settings(user_id)
    )


    if data == "panel:service":
        status = "مقفل للتحويل" if _release_locked() else "التشغيل متاح"
        await _panel_replace(query, "🧰 الصيانة\nالحالة: " + status, reply_markup=_service_keyboard())
        return
    if data in ("panel:release_prepare_confirm", "panel:release_resume_confirm"):
        resume = data == "panel:release_resume_confirm"
        if _TRANSFER_PREPARING or resume != _release_locked():
            await _panel_replace(query, "تغيرت حالة النظام.", reply_markup=_service_keyboard())
            return
        await _panel_replace(query, "تأكيد استئناف التشغيل؟" if resume else "تأكيد القفل وحفظ نسخة التحويل؟", reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("تأكيد", callback_data="panel:release_resume" if resume else "panel:release_prepare")],
            [InlineKeyboardButton("رجوع", callback_data="panel:service")]]))
        return
    if data == "panel:administration":
        rows = [[InlineKeyboardButton("📊 الإحصائيات العامة", callback_data="panel:stats")],
                [InlineKeyboardButton("👤 صلاحيات الأعضاء والمشرفين", callback_data="panel:permissions")],
                [InlineKeyboardButton("⚙️ صلاحيات ومميزات النشر", callback_data="panel:pub:home")]]
        if _is_bot_owner(user_id):
            rows.insert(0, [InlineKeyboardButton("🛂 صلاحيات الدخول", callback_data="panel:access")])
        await _panel_replace(query, "🧩 الإدارة", reply_markup=InlineKeyboardMarkup(rows))
        return
    if data == "panel:compose":
        await start_publishing_session(query.from_user, context)
        return
    if data == "panel:publishing":
        rows = [
            [InlineKeyboardButton("✍️ تجهيز منشور", callback_data="panel:compose")],
            [InlineKeyboardButton("🗂️ جهات النشر", callback_data="panel:destinations")],
            [InlineKeyboardButton("⏰ الجدولة وإعادة النشر", callback_data="panel:schedule")],
            [InlineKeyboardButton("👍 التصويت والتفاعلات", callback_data="panel:reactions")],
            [InlineKeyboardButton("📌 تثبيت المنشورات", callback_data="panel:pin")],
            [InlineKeyboardButton("📊 نتائج النشر", callback_data="report:home")],
        ]
        await _panel_replace(query, "📣 النشر\nلتجهيز منشور أرسل OK في الخاص.", reply_markup=InlineKeyboardMarkup(rows))
        return
    if data.startswith("panel:pub:"):
        if data.split(":")[2] != "find":
            context.user_data.pop("permission_search_pending", None)
        try:
            await _publishing_permissions_panel(query, context, data)
        except (ValueError, IndexError):
            await query.answer("قائمة أو حساب غير صالح.", show_alert=True)
        return
    if data.startswith("panel:access"):
        await _handle_admin_access(query, context, data)
        return
    _ADMIN_ACCESS_PENDING.discard(user_id)
    if data == "perm:search":
        context.user_data.pop("publishing_feature_search", None)
        if panel_state.get(user_id) == PANEL_WAIT_REACTION_PROMPT:
            panel_state.pop(user_id, None)
        context.user_data["permission_search_pending"] = True
        await _panel_replace(
            query,
            "🔎 أرسل الاسم المعروف أو معرّف Telegram للمستخدم. البحث لا يمنح صلاحية.",
            reply_markup=InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            "إلغاء البحث", callback_data="perm:search_cancel"
                        )
                    ]
                ]
            ),
        )
        return
    context.user_data.pop("permission_search_pending", None)
    if data == "perm:search_cancel":
        await _panel_replace(
            query, "🛡️ إدارة الأذونات", reply_markup=permissions_root_keyboard(query.from_user.id)
        )
        return
    if data.startswith("perm:list:"):
        try:
            _, _, category, page = data.split(":")
            caption, keyboard = _permissions_category(
                category, int(page), query.from_user
            )
        except ValueError:
            await query.answer("قائمة أو صفحة غير صالحة.", show_alert=True)
            return
        await _panel_replace(query, caption, reply_markup=keyboard)
        return
    if data.startswith("perm:search_page:"):
        try:
            caption, keyboard = _permissions_search_page(
                context.user_data.get("permission_search_query", ""),
                int(data.rsplit(":", 1)[1]),
                query.from_user,
            )
        except ValueError:
            await _panel_replace(
                query,
                "أعد فتح البحث لإدخال اسم أو معرّف.",
                reply_markup=permissions_root_keyboard(query.from_user.id),
            )
            return
        await _panel_replace(query, caption, reply_markup=keyboard)
        return
    if data.startswith("perm:user:") or data.startswith("perm:user_toggle:"):
        try:
            parts = data.split(":")
            target = int(parts[2])
            if target <= 0:
                raise ValueError()
        except (ValueError, IndexError):
            await query.answer("مستخدم غير صالح.", show_alert=True)
            return
        if parts[1] == "user_toggle":
            field = parts[3] if len(parts) == 4 else ""
            if field not in (
                "publishing_enabled",
                "tools_enabled",
                "reactions_feature_enabled",
                "pin_feature_enabled",
                "scheduling_enabled",
            ):
                return
            policy = get_settings(target)
            if not await _commit_admin_change(
                context,
                query.message,
                policy,
                actor_id=user_id,
                **{field: not _feature_value(target, field, "enabled")},
            ):
                return
        await _panel_replace(
            query,
            f"⚙️ {_permissions_user_label(target, _permissions_user_names(query.from_user))}\nتطبق القيود فوراً. العرض والبحث لا يمنحان صلاحيات ولا يستبدلان صلاحيات المجموعة أو التصريح المؤقت.",
            reply_markup=_user_controls_keyboard(target),
        )
        return

    if data == "panel:release_prepare":
        await _panel_replace(query, "🔐 OK | جاري القفل قبل التحديث… 15%\nانتظار العمليات الجارية ثم حفظ نسخة موثقة.\nلا تضغط الزر مرة أخرى.", reply_markup=None)
        ready = await _prepare_release_backup(context.bot)
        text = ("✅ 🔐 تم القفل وحفظ نسخة التحويل بنجاح. تظل الحالة مقفلة حتى الاستئناف."
                if ready else (("⚠️ بقي القفل فعالاً؛ استخدم الاستئناف بعد التحقق.\n" if _release_locked()
                                else "↩️ لم يُعتمد قفل جديد؛ عادت حالة التشغيل السابقة.\n")
                               + _LAST_RELEASE_RESULT.get("message", "تعذر تحديد نتيجة التحضير؛ راجع سجل release_prepare.")))
        await _panel_replace(query, text, reply_markup=_service_keyboard())
        return
    if data == "panel:release_resume":
        await _resume_after_release()
        await query.message.reply_text(
            "▶️ تم استئناف التشغيل مع الاحتفاظ بالأصوات والمرات المتبقية."
        )
        return
    # ====== الإحصاءات (اختيار مجموعة أولاً) ======
    if data == "panel:stats":
        # استخرج كل المجموعات التي لديها أي منشور مسجّل في campaign_base_msg
        chat_ids = set()
        for key in campaign_base_msg.keys():
            if isinstance(key, tuple) and len(key) >= 2:
                chat_ids.add(int(key[1]))
            elif isinstance(key, str):
                ss = key.strip()
                # دعم صيغ النسخ الاحتياطي: "camp|chat" أو "camp::chat"
                if "|" in ss:
                    try:
                        chat_ids.add(int(ss.split("|", 1)[1].strip()))
                    except Exception:
                        pass
                elif "::" in ss:
                    try:
                        chat_ids.add(int(ss.split("::", 1)[1].strip()))
                    except Exception:
                        pass
        if not chat_ids:
            try:
                await _panel_replace(
                    query,
                    "لا توجد مجموعات تحتوي منشورات بعد.",
                    reply_markup=InlineKeyboardMarkup(
                        [
                            [
                                InlineKeyboardButton(
                                    "🏠 القائمة الرئيسية", callback_data="panel:back"
                                )
                            ]
                        ]
                    ),
                )
            except Exception:
                pass
            return

        rows = []
        for cid in sorted(chat_ids):
            title = known_chats.get(cid, {}).get("title", str(cid))
            rows.append(
                [
                    InlineKeyboardButton(
                        f"👥 {title}", callback_data=f"panel:stats:chat:{cid}"
                    )
                ]
            )

        rows.append([InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")])
        try:
            await _panel_replace(
                query,
                "اختر مجموعة لعرض أحدث منشور وإحصاءاته:",
                reply_markup=InlineKeyboardMarkup(rows),
            )
        except Exception:
            pass
        return

    if data.startswith("panel:stats:chat:"):
        try:
            chat_id = int(data.split(":")[3])
        except Exception:
            return

        # ابحث عن كل الحملات التي لها base_msg لهذه المجموعة
        camp_ids_for_chat = set()
        for key, base_mid in campaign_base_msg.items():
            try:
                if isinstance(key, tuple) and len(key) >= 2:
                    camp_id, cid = int(key[0]), int(key[1])
                elif isinstance(key, str):
                    ss = key.strip()
                    if "|" in ss:
                        camp_id, cid = map(lambda x: int(x.strip()), ss.split("|", 1))
                    elif "::" in ss:
                        camp_id, cid = map(lambda x: int(x.strip()), ss.split("::", 1))
                    else:
                        continue
                else:
                    continue
                if cid == chat_id:
                    camp_ids_for_chat.add(camp_id)
            except Exception:
                continue

        if not camp_ids_for_chat:
            # احتياط: قد تكون الرسائل في campaign_messages فقط
            try:
                await _panel_replace(
                    query,
                    "لا توجد منشورات مسجّلة لهذه المجموعة.",
                    reply_markup=InlineKeyboardMarkup(
                        [
                            [
                                InlineKeyboardButton(
                                    "⬅️ رجوع للمجموعات", callback_data="panel:stats"
                                )
                            ]
                        ]
                    ),
                )
            except Exception:
                pass
            return

        # اختر أحدث حملة (أكبر رقم)
        camp_id = max(camp_ids_for_chat)

        # احضر base_mid لهذه الحملة في هذه المجموعة
        base_mid = campaign_base_msg.get((camp_id, chat_id))
        if base_mid is None:
            # دعم صيغ النص من النسخ الاحتياطي
            base_mid = campaign_base_msg.get(
                f"{camp_id}|{chat_id}"
            ) or campaign_base_msg.get(f"{camp_id}::{chat_id}")

        # إجمالي الحملة (كل الوجهات) للمعلومة العامة
        cc = campaign_counters.get(camp_id) or {}
        tot_like = int(cc.get("like", 0))
        tot_dislike = int(cc.get("dislike", 0))
        voters_count = len(cc.get("voters", {}) or {})

        # الإحصاء الخاص بهذه المجموعة فقط
        rec = (
            reactions_counters.get((chat_id, base_mid), {})
            if base_mid is not None
            else {}
        )
        like = int(rec.get("like", 0))
        dislike = int(rec.get("dislike", 0))

        title = known_chats.get(chat_id, {}).get("title", str(chat_id))
        text = (
            f"📊 أحدث منشور في {title}\n"
            f"منشور #{camp_id}\n"
            f"——————————————\n"
            + (
                (_poll_statistics(rec, cc) + "\n")
                if cc.get("poll")
                else f"👍 هذه المجموعة: {like}\n👎 هذه المجموعة: {dislike}\n"
            )
            + f"———\n📦 إجمالي الحملة #{camp_id}\n"
            + (
                (_poll_statistics(cc, cc) + "\n")
                if cc.get("poll")
                else f"👍 الإجمالي: {tot_like}\n👎 الإجمالي: {tot_dislike}\n"
            )
            + f"👥 المصوّتون الفريدون: {voters_count}\n"
        )

        # أزرار بسيطة: (1) اختيار منشور آخر لنفس المجموعة (اختياري) (2) الجدولة الحالية (بدون منطق جديد)
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        "📊 عرض التقييم الكامل", callback_data=f"show_stats:{camp_id}"
                    )
                ],
                [
                    InlineKeyboardButton(
                        "📦 اختيار منشور آخر لهذه المجموعة",
                        callback_data=f"panel:stats:list_camps:{chat_id}",
                    )
                ],
                [InlineKeyboardButton("⬅️ رجوع للمجموعات", callback_data="panel:stats")],
            ]
        )

        schedule_lines = _campaign_schedule_lines(camp_id)
        if schedule_lines:
            text += "\n\n" + "\n".join(schedule_lines)
        try:
            await _panel_replace(query, text, reply_markup=kb)
        except Exception:
            pass
        return

    if data.startswith("panel:stats:list_camps:"):
        try:
            chat_id = int(data.split(":")[3])
        except Exception:
            return

        camp_ids_for_chat = set()
        for key in campaign_base_msg.keys():
            try:
                if isinstance(key, tuple) and len(key) >= 2:
                    camp_id, cid = int(key[0]), int(key[1])
                elif isinstance(key, str):
                    ss = key.strip()
                    if "|" in ss:
                        camp_id, cid = map(lambda x: int(x.strip()), ss.split("|", 1))
                    elif "::" in ss:
                        camp_id, cid = map(lambda x: int(x.strip()), ss.split("::", 1))
                    else:
                        continue
                else:
                    continue
                if cid == chat_id:
                    camp_ids_for_chat.add(camp_id)
            except Exception:
                continue

        if not camp_ids_for_chat:
            try:
                await _panel_replace(
                    query,
                    "لا توجد منشورات أخرى لهذه المجموعة.",
                    reply_markup=InlineKeyboardMarkup(
                        [
                            [
                                InlineKeyboardButton(
                                    "⬅️ رجوع",
                                    callback_data=f"panel:stats:chat:{chat_id}",
                                )
                            ]
                        ]
                    ),
                )
            except Exception:
                pass
            return

        title = known_chats.get(chat_id, {}).get("title", str(chat_id))
        rows = [
            [
                InlineKeyboardButton(
                    f"📦 المنشور #{cid}", callback_data=f"panel:stats:camp:{cid}"
                )
            ]
            for cid in sorted(camp_ids_for_chat, reverse=True)[:10]
        ]
        rows.append(
            [
                InlineKeyboardButton(
                    "⬅️ رجوع", callback_data=f"panel:stats:chat:{chat_id}"
                )
            ]
        )
        try:
            await _panel_replace(
                query,
                f"اختر منشورًا من {title}:",
                reply_markup=InlineKeyboardMarkup(rows),
            )
        except Exception:
            pass
        return

    # ====== قائمة الإحصاءات: تفاصيل حملة محددة (حسب الوجهة) ======
    if data.startswith("panel:stats:camp:"):
        try:
            camp_id = int(data.split(":")[3])
        except Exception:
            return

        # جرّب الأزواج من campaign_messages
        pairs = list(campaign_messages.get(camp_id, []) or [])

        # إن لم توجد، استخرج الوجهات مباشرة من campaign_base_msg لنفس الحملة
        if not pairs:
            used = set()
            for k, bm in list(campaign_base_msg.items()):
                cid = None
                if isinstance(k, tuple) and len(k) >= 2 and int(k[0]) == camp_id:
                    cid = int(k[1])
                elif isinstance(k, str):
                    sss = k.strip()
                    if "|" in sss:
                        a, b = sss.split("|", 1)
                        try:
                            if int(a.strip()) == camp_id:
                                cid = int(b.strip())
                        except Exception:
                            cid = None
                    elif "::" in sss:
                        a, b = sss.split("::", 1)
                        try:
                            if int(a.strip()) == camp_id:
                                cid = int(b.strip())
                        except Exception:
                            cid = None
                if cid is not None and cid not in used:
                    used.add(cid)
                    pairs.append((cid, bm))

        if not pairs:
            try:
                await _panel_replace(
                    query,
                    "لا توجد رسائل مسجّلة لهذه الحملة.",
                    reply_markup=InlineKeyboardMarkup(
                        [
                            [
                                InlineKeyboardButton(
                                    "⬅️ رجوع للحملات", callback_data="panel:stats"
                                )
                            ],
                            [
                                InlineKeyboardButton(
                                    "🏠 القائمة الرئيسية", callback_data="panel:back"
                                )
                            ],
                        ]
                    ),
                )
            except Exception:
                pass
            return

        # ابنِ السطور من العدّادات
        lines = [f"📊 إحصاءات الحملة #{camp_id} حسب الوجهة:"]
        seen = set()
        for cid, _mid in pairs:
            if cid in seen:
                continue
            seen.add(cid)

            base_mid = campaign_base_msg.get((camp_id, cid))
            if base_mid is None:
                base_mid = campaign_base_msg.get(
                    f"{camp_id}|{cid}"
                ) or campaign_base_msg.get(f"{camp_id}::{cid}")

            if not base_mid:
                like = dislike = 0
                rec = {}
            else:
                rec = reactions_counters.get((cid, base_mid), {"like": 0, "dislike": 0})
                like = int(rec.get("like", 0))
                dislike = int(rec.get("dislike", 0))

            title = known_chats.get(cid, {}).get("title", str(cid))
            definition = campaign_counters.get(camp_id, {})
            lines.append(
                f"• {title} — "
                + (
                    _poll_statistics(rec, definition)
                    if definition.get("poll")
                    else f"👍 {like} | 👎 {dislike}"
                )
            )

        text = "\n".join(lines)
        schedule_lines = _campaign_schedule_lines(camp_id)
        if schedule_lines:
            text += "\n\n" + "\n".join(schedule_lines)
        try:
            await _panel_replace(
                query,
                text,
                reply_markup=InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                "⬅️ رجوع للحملات", callback_data="panel:stats"
                            )
                        ],
                        [
                            InlineKeyboardButton(
                                "🏠 القائمة الرئيسية", callback_data="panel:back"
                            )
                        ],
                    ]
                ),
            )
        except Exception:
            pass
        return

    # ====== الوجهات (لوحة المسؤول) ======
    if data == "panel:destinations":
        # لائحة كل الوجهات المعروفة مع تفعيل/تعطيل
        disabled = s.setdefault("disabled_chats", set())
        rows = []

        # اعرض كل known_chats (أو صِفِّها حسب حاجتك)
        for cid in sorted(known_chats.keys()):
            info = known_chats.get(cid, {})
            title = info.get("title", str(cid))
            badge = "⛔" if cid in disabled else "✅"
            rows.append(
                [
                    InlineKeyboardButton(
                        f"{badge} {title}", callback_data=f"panel:toggle_chat:{cid}"
                    )
                ]
            )

        rows.append(
            [
                InlineKeyboardButton(
                    "💾 حفظ إعداد الوجهات", callback_data="panel:dest_save"
                )
            ]
        )
        rows.append([InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")])

        try:
            await _panel_replace(
                query,
                "فعّل/عطّل الوجهات المطلوبة ثم احفظ:",
                reply_markup=InlineKeyboardMarkup(rows),
            )
        except Exception:
            pass
        return

    if data.startswith("panel:toggle_chat:"):
        try:
            cid = int(data.split(":")[2])
        except Exception:
            return

        disabled = s.setdefault("disabled_chats", set())
        changed = set(disabled)
        if cid in changed:
            changed.remove(cid)
        else:
            changed.add(cid)
        if not await _commit_admin_change(
            context, query.message, s, actor_id=user_id, disabled_chats=changed
        ):
            return
        disabled = s["disabled_chats"]

        # أعد بناء نفس القائمة بسرعة
        rows = []
        for xcid in sorted(known_chats.keys()):
            info = known_chats.get(xcid, {})
            title = info.get("title", str(xcid))
            badge = "⛔" if xcid in disabled else "✅"
            rows.append(
                [
                    InlineKeyboardButton(
                        f"{badge} {title}", callback_data=f"panel:toggle_chat:{xcid}"
                    )
                ]
            )
        rows.append(
            [
                InlineKeyboardButton(
                    "💾 حفظ إعداد الوجهات", callback_data="panel:dest_save"
                )
            ]
        )
        rows.append([InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")])

        try:
            await query.edit_message_reply_markup(
                reply_markup=InlineKeyboardMarkup(rows)
            )
        except Exception:
            pass
        return

    if data == "panel:dest_save":
        add_log(user_id, "حفظ إعداد الوجهات")
        save_state()
        try:
            await context.bot.send_message(
                chat_id=user_id, text="💾 تم حفظ إعداد الوجهات."
            )
        except Exception:
            pass
        # ترجيع للمينيو
        try:
            await _panel_replace(
                query,
                "🛠️ لوحة التحكّم الرئيسية",
                reply_markup=panel_main_keyboard(user_id),
            )
        except Exception:
            pass
        return

    # ====== الجدولة / الإعادة (لوحة المسؤول) ======
    if data == "panel:sched_lock" or data.startswith(
        ("panel:sched_int:", "panel:sched_count:")
    ):
        if data == "panel:sched_lock":
            changes = {
                "schedule_locked": not global_settings.get("schedule_locked", False)
            }
        else:
            try:
                value = int(data.rsplit(":", 1)[1])
            except ValueError:
                await query.answer("قيمة جدولة غير صحيحة.", show_alert=True)
                return
            if data.startswith("panel:sched_int:") and value in (
                7200,
                14400,
                21600,
                43200,
            ):
                changes = {"rebroadcast_interval_seconds": value}
            elif data.startswith("panel:sched_count:") and value in (0, 2, 4, 8, 12):
                changes = {"rebroadcast_total": value}
            else:
                await query.answer("قيمة جدولة غير مدعومة.", show_alert=True)
                return
        if not await _commit_admin_change(
            context, query.message, global_settings, actor_id=user_id, **changes
        ):
            return
        await _panel_replace(
            query,
            "💾 تم حفظ إعداد الحملات الجديدة. لم تتغير مواعيد أو مرات الحملات القائمة.",
            reply_markup=_admin_schedule_keyboard(),
        )
        return

    if data == "panel:schedule":
        on = global_settings.get("scheduling_enabled", True)
        kb = _admin_schedule_keyboard()
        try:
            await _panel_replace(
                query,
                f"⏱️ الإعادة: *{'مفعّلة' if on else 'معطّلة'}*"
                + "\n"
                + "\n".join(_campaign_schedule_lines()),
                reply_markup=kb,
                parse_mode="Markdown",
            )
        except Exception:
            pass
        return

    if data == "panel:sched_toggle":
        gs = global_settings
        now_flag = not gs.get("scheduling_enabled", True)
        if not await _commit_admin_change(
            context, query.message, gs, actor_id=user_id, scheduling_enabled=now_flag
        ):
            return
        _restore_rebroadcasts(context.application)
        add_log(user_id, f"{'تشغيل' if now_flag else 'إيقاف'} خدمة الجدولة مركزيًا")
        save_state()
        # أعِد فتح نفس القائمة بحالتها الجديدة
        on = gs.get("scheduling_enabled", True)
        kb = _admin_schedule_keyboard()
        try:
            await _panel_replace(
                query,
                f"✅ تم {'تشغيل' if now_flag else 'إيقاف'} خدمة الجدولة.\n\n⏱️ الإعادة: *{'مفعّلة' if on else 'معطّلة'}*"
                + "\n"
                + "\n".join(_campaign_schedule_lines()),
                reply_markup=kb,
                parse_mode="Markdown",
            )
        except Exception:
            pass
        return

    if data == "panel:sched_stop_menu":
        uniq_cids = set()
        for rec in active_rebroadcasts.values():
            uniq_cids.update(rec["payload"].get("chosen_chats", []))
        rows = []
        for cid in sorted(uniq_cids):
            title = known_chats.get(cid, {}).get("title", str(cid))
            rows.append(
                [
                    InlineKeyboardButton(
                        f"⛔ إيقاف لِـ {title}", callback_data=f"panel:sched_stop:{cid}"
                    )
                ]
            )
        if rows:
            rows.insert(
                0,
                [
                    InlineKeyboardButton(
                        "⛔ إيقاف جميع الإعادات", callback_data="panel:sched_stop:all"
                    )
                ],
            )
        else:
            rows = [
                [
                    InlineKeyboardButton(
                        "لا توجد إعادات جارية", callback_data="panel:back"
                    )
                ]
            ]
        rows.append([InlineKeyboardButton("⬅️ رجوع", callback_data="panel:schedule")])
        try:
            await _panel_replace(
                query,
                "اختر وجهة لإيقاف الإعادات الجارية:",
                reply_markup=InlineKeyboardMarkup(rows),
            )
        except Exception:
            pass
        return

    if data.startswith("panel:sched_stop:"):
        _, _, target = data.split(":")
        removed = 0
        for name, rec in list(active_rebroadcasts.items()):
            if target == "all" or int(target) in set(
                rec["payload"].get("chosen_chats", [])
            ):
                removed += int(_stop_rebroadcast(context, name))
        save_state(sync=True)
        if removed and not await _confirm_remote_state(context.bot):
            await query.message.reply_text(
                "⚠️ الإيقاف فعال محلياً، لكن حفظه في مجموعة النسخ لم يتأكد."
            )
            return
        txt = (
            "⛔ لا توجد إعادات لإيقافها."
            if removed == 0
            else f"⛔ تم إيقاف {removed} مهمة إعادة."
        )
        # أعِد فتح قائمة الإعادة مع إشعار
        gs = global_settings
        on = gs.get("scheduling_enabled", True)
        kb = _admin_schedule_keyboard()
        try:
            await _panel_replace(
                query,
                f"{txt}\n\n⏱️ الإعادة: *{'مفعّلة' if on else 'معطّلة'}*"
                + "\n"
                + "\n".join(_campaign_schedule_lines()),
                reply_markup=kb,
                parse_mode="Markdown",
            )
        except Exception:
            pass
        return

    # ====== التفاعلات ======
    if data == "panel:reactions":
        await _render_poll_display_panel(query)
        return

    if data == "panel:react_toggle":
        now = not global_settings.get("reactions_feature_enabled", True)
        if not await _commit_admin_change(
            context,
            query.message,
            global_settings,
            actor_id=user_id,
            reactions_feature_enabled=now,
        ):
            return
        action_label = "\u062a\u0634\u063a\u064a\u0644" if now else "\u0625\u064a\u0642\u0627\u0641"
        add_log(user_id, f"{action_label} \u062e\u062f\u0645\u0629 \u0627\u0644\u062a\u0641\u0627\u0639\u0644\u0627\u062a \u0645\u0631\u0643\u0632\u064a\u064b\u0627")
        save_state()
        await _render_poll_display_panel(query)
        return

    if data == "panel:poll_display_toggle":
        # Stale legacy buttons must never toggle a preference implicitly.
        await query.answer("\u0627\u062e\u062a\u0631 \u0648\u0636\u0639 \u0627\u0644\u0639\u0631\u0636 \u0627\u0644\u0645\u0637\u0644\u0648\u0628.", show_alert=False)
        await _render_poll_display_panel(query)
        return

    if data.startswith("panel:poll_option_limit:"):
        try:
            limit = int(data.rsplit(":", 1)[1])
        except ValueError:
            return
        if limit not in (20, 25, 35, 48):
            return
        if limit != _poll_option_text_limit():
            if not await _commit_admin_change(
                context,
                query.message,
                global_settings,
                actor_id=user_id,
                poll_option_text_limit=limit,
            ):
                return
            add_log(user_id, f"\u062a\u063a\u064a\u064a\u0631 \u0627\u0644\u062d\u062f \u0627\u0644\u0623\u0642\u0635\u0649 \u0644\u0646\u0635 \u062e\u064a\u0627\u0631 \u0627\u0644\u062a\u0635\u0648\u064a\u062a \u0625\u0644\u0649 {limit} \u062d\u0631\u0641\u064b\u0627")
        await _render_poll_display_panel(query)
        return

    if data in ("panel:poll_display:traditional", "panel:poll_display:enhanced"):
        enabled = data.endswith(":enhanced")
        if enabled != _poll_display_enhanced():
            if not await _commit_admin_change(
                context,
                query.message,
                global_settings,
                actor_id=user_id,
                poll_display_enhanced=enabled,
            ):
                return
            add_log(
                user_id,
                "\u062a\u063a\u064a\u064a\u0631 \u0639\u0631\u0636 \u0627\u0644\u062a\u0635\u0648\u064a\u062a \u0625\u0644\u0649 "
                + ("\u0627\u0644\u0645\u062d\u0633\u0651\u0646" if enabled else "\u0627\u0644\u062a\u0642\u0644\u064a\u062f\u064a"),
            )
        await _render_poll_display_panel(query)
        return

    # ====== التثبيت ======
    if data == "panel:pin":
        on = global_settings.get("pin_feature_enabled", True)
        rows = [
            [
                InlineKeyboardButton(
                    f"{'⏹️ إيقاف' if on else '▶️ تشغيل'} التثبيت",
                    callback_data="panel:pin_toggle",
                )
            ],
            [InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")],
        ]
        try:
            await _panel_replace(
                query,
                f"📌 حالة التثبيت: *{'مفعّل' if on else 'معطّل'}*",
                reply_markup=InlineKeyboardMarkup(rows),
                parse_mode="Markdown",
            )
        except Exception:
            pass
        return

    if data == "panel:pin_toggle":
        now = not global_settings.get("pin_feature_enabled", True)
        if not await _commit_admin_change(
            context,
            query.message,
            global_settings,
            actor_id=user_id,
            pin_feature_enabled=now,
        ):
            return
        add_log(user_id, f"{'تشغيل' if now else 'إيقاف'} خدمة التثبيت مركزيًا")
        save_state()
        on = global_settings.get("pin_feature_enabled", True)
        rows = [
            [
                InlineKeyboardButton(
                    f"{'⏹️ إيقاف' if on else '▶️ تشغيل'} التثبيت",
                    callback_data="panel:pin_toggle",
                )
            ],
            [InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")],
        ]
        try:
            await _panel_replace(
                query,
                f"✅ تم {'تشغيل' if now else 'إيقاف'} التثبيت.\n\n📌 الحالة: *{'مفعّل' if on else 'معطّل'}*",
                reply_markup=InlineKeyboardMarkup(rows),
                parse_mode="Markdown",
            )
        except Exception:
            pass
        return

    # ====== الأذونات ======
    if data == "panel:permissions":
        try:
            await _panel_replace(
                query,
                "🛡️ إدارة الأذونات\nاختر الفئة. لا تظهر سجلات الناخبين أو المستخدمون العاديون في قوائم الإدارة.",
                reply_markup=permissions_root_keyboard(query.from_user.id),
            )
        except Exception:
            pass
        return

    if data.startswith("perm:chat:"):
        try:
            parts = data.split(":")
            cid = int(parts[2])
            page = int(parts[3]) if len(parts) == 4 else 0
            if len(parts) not in (3, 4):
                raise ValueError()
        except (ValueError, IndexError):
            await query.answer("وجهة أو صفحة غير صالحة.", show_alert=True)
            return
        admins = await refresh_admins_for_chat(context, cid)
        page = min(max(0, page), max(0, (len(admins) - 1) // 10))
        context.user_data.setdefault("permission_admin_pages", {})[cid] = page
        keyboard, caption = _permissions_admin_page(cid, admins, page)
        try:
            await _panel_replace(
                query,
                f"👤 مشرفو {str(known_chats.get(cid, {}).get('title', cid))[:80]}\n{caption}\nفعّل/عطّل ثم احفظ.",
                reply_markup=keyboard,
            )
        except Exception:
            pass
        return

    if data.startswith("perm:toggle:"):
        _, _, chat_id, uid = data.split(":")
        chat_id = int(chat_id)
        uid = int(uid)
        blocked = group_permissions.setdefault(chat_id, {}).setdefault(
            "blocked_admins", set()
        )
        now_blocked = None
        changed = set(blocked)
        now_blocked = uid not in changed
        if now_blocked:
            changed.add(uid)
        else:
            changed.remove(uid)
        if not await _commit_admin_change(
            context,
            query.message,
            group_permissions[chat_id],
            actor_id=user_id,
            blocked_admins=changed,
        ):
            return
        blocked = group_permissions[chat_id]["blocked_admins"]

        # إعادة بناء الكيبورد فورًا
        admins = await refresh_admins_for_chat(context, chat_id)
        page = context.user_data.get("permission_admin_pages", {}).get(chat_id, 0)
        keyboard, caption = _permissions_admin_page(chat_id, admins, page)

        # إشعار باسم المشرف والمجموعة
        try:
            name = _permissions_user_label(
                uid, {adm["id"]: adm["name"] for adm in admins}
            )
        except Exception:
            name = str(uid)
        title = known_chats.get(chat_id, {}).get("title", str(chat_id))
        action_label = "\u0625\u064a\u0642\u0627\u0641" if now_blocked else "\u062a\u0641\u0639\u064a\u0644"
        msg = f"\u2705 {action_label} \u0635\u0644\u0627\u062d\u064a\u0629 {name} \u0628\u0645\u062c\u0645\u0648\u0639\u0629 {title}.\n\n{caption}"
        try:
            await _panel_replace(query, msg, reply_markup=keyboard)
        except Exception:
            pass
        return

    if data.startswith("perm:save:"):
        _, _, chat_id = data.split(":")
        chat_id = int(chat_id)
        add_log(user_id, "حفظ إعداد أذونات مشرفي وجهة")
        save_state()
        title = known_chats.get(chat_id, {}).get("title", str(chat_id))

        blocked = sorted(
            group_permissions.setdefault(chat_id, {}).setdefault(
                "blocked_admins", set()
            )
        )
        names = []
        try:
            admins = await refresh_admins_for_chat(context, chat_id)
            m = {a["id"]: a["name"] for a in admins}
            names = [_permissions_user_label(uid, m) for uid in blocked[:10]]
        except Exception:
            names = [str(uid) for uid in blocked[:10]]

        summary = f"💾 تم حفظ أذونات المشرفين للوجهة: {title}"
        if names:
            summary += "\n🚫 الموقوفون: " + ", ".join(names)
            if len(blocked) > 10:
                summary += f"\nو{len(blocked) - 10} مستخدمين إضافيين؛ راجع قائمة القيود الصريحة."
        try:
            await context.bot.send_message(chat_id=user_id, text=summary)
        except Exception:
            pass
        return

    # ====== النسخ الاحتياطي اليدوي ======
    if data == "panel:backup":
        await _panel_replace(query, "💾 OK | جاري إنشاء النسخة الاحتياطية… 10%\nحفظ الحالة المحلية", reply_markup=None)
        try:
            if not save_state(sync=True):
                await _panel_replace(query, "⚠️ OK | تعذّر حفظ الحالة المحلية؛ لم تبدأ عملية الرفع.", reply_markup=_service_keyboard())
                return
        except Exception as exc:
            logger.warning("manual_backup_local_failed type=%s", type(exc).__name__)
            await _panel_replace(query, "⚠️ OK | تعذّر حفظ الحالة المحلية؛ تم تسجيل الخطأ.", reply_markup=_service_keyboard())
            return
        if not TG_BACKUP_CHAT_ID:
            await _panel_replace(query, "💾 OK | تم الحفظ محلياً فقط.\n⚠️ مجموعة النسخ الاحتياطي غير مهيأة.", reply_markup=_service_keyboard())
            return
        await _panel_replace(query, "💾 OK | جاري إنشاء النسخة الاحتياطية… 45%\nإعداد ورفع نسخة تيليجرام\nلا تضغط الزر مرة أخرى حتى تظهر النتيجة.", reply_markup=None)
        res = await backup_to_tg(context.bot, reason="panel")
        ok = (res is True) or (isinstance(res, dict) and bool(res.get("ok", True)))
        pinned = _LAST_BACKUP_RESULT.get("pinned")
        size_b = _LAST_BACKUP_RESULT.get("bytes")
        if ok:
            size_line = f"\n📦 الحجم: {size_b:,} بايت" if isinstance(size_b, int) else ""
            pin_line = "\n📌 تم تثبيت مرجع النسخة." if pinned is True else "\n📌 تم حفظ المرجع للاسترجاع."
            text = "✅ OK | اكتملت النسخة الاحتياطية بنجاح." + size_line + pin_line
        else:
            text = "⚠️ OK | تعذّر إكمال النسخة الاحتياطية. تم تسجيل مرحلة الفشل؛ لم يبدأ طلب ثانٍ تلقائياً."
        await _panel_replace(query, text, reply_markup=_service_keyboard())
        return

    # ====== وضع الصيانة ======
    if data == "panel:maintenance":
        on = global_settings.get("maintenance_mode", False)
        rows = [
            [
                InlineKeyboardButton(
                    f"{'⏹️ إيقاف' if on else '▶️ تشغيل'} وضع الصيانة",
                    callback_data="panel:maint_toggle",
                )
            ],
            [InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")],
        ]
        try:
            await _panel_replace(
                query,
                f"🛠️ حالة الوضع: *{'مفعل' if on else 'معطل'}*",
                reply_markup=InlineKeyboardMarkup(rows),
                parse_mode="Markdown",
            )
        except Exception:
            pass
        return

    if data == "panel:maint_toggle":
        if not await _commit_admin_change(
            context,
            query.message,
            global_settings,
            maintenance_mode=not global_settings.get("maintenance_mode", False),
            actor_id=user_id,
        ):
            return
        on = global_settings["maintenance_mode"]
        add_log(user_id, f"{'تفعيل' if on else 'إلغاء'} وضع الصيانة")
        note = (
            "🛠️ نظام النشر تحت الصيانة والتحديث حاليًا."
            if on
            else "✅ تم إلغاء وضع الصيانة. عاد النظام للعمل."
        )
        for uid in list(sessions.keys()):
            try:
                await context.bot.send_message(chat_id=uid, text=note)
            except Exception:
                pass
        for uid, rec in list(temp_grants.items()):
            if rec and not rec.get("used"):
                try:
                    await context.bot.send_message(chat_id=uid, text=note)
                except Exception:
                    pass
        save_state()
        rows = [
            [
                InlineKeyboardButton(
                    f"{'⏹️ إيقاف' if on else '▶️ تشغيل'} وضع الصيانة",
                    callback_data="panel:maint_toggle",
                )
            ],
            [InlineKeyboardButton("⬅️ رجوع", callback_data="panel:back")],
        ]
        try:
            await _panel_replace(
                query,
                f"تم {'تفعيل' if on else 'إيقاف'} وضع الصيانة.",
                reply_markup=InlineKeyboardMarkup(rows),
            )
        except Exception:
            pass
        return

    # ====== خروج نهائي من اللوحة ======
    if data == "panel:exit":
        _ADMIN_PANEL_SESSIONS.pop(user_id, None)
        _ACTIVE_ADMIN_UI.pop(user_id, None)
        _ADMIN_ACCESS_PENDING.discard(user_id)
        try:
            panel_state.pop(user_id, None)
        except Exception:
            pass
        # حذف رسالة اللوحة الحالية أو إزالة أزرارها
        try:
            await context.bot.delete_message(
                chat_id=query.message.chat_id, message_id=query.message.message_id
            )
        except Exception:
            try:
                await query.edit_message_reply_markup(reply_markup=None)
            except Exception:
                pass
        try:
            await context.bot.send_message(
                chat_id=user_id, text="👋 تم الخروج من لوحة التحكّم."
            )
        except Exception:
            pass
        return

    # ====== رجوع إلى القائمة الرئيسية ======
    if data == "panel:back":
        try:
            await _panel_replace(
                query,
                "🛠️ لوحة التحكّم الرئيسية",
                reply_markup=panel_main_keyboard(user_id),
            )
        except Exception:
            pass
        return


async def cmd_ping(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        await update.effective_message.reply_text("pong")
    except Exception:
        pass


async def send_maintenance_notice(bot, chat_id: int):
    caption = "🛠️ نظام النشر تحت الصيانة والتحديث حاليًا."
    for p in ("/mnt/data/nook.jpg", "nook.jpg"):
        try:
            with open(p, "rb") as f:
                await bot.send_photo(chat_id=chat_id, photo=f, caption=caption)
                return
        except Exception:
            continue
    # fallback بدون صورة
    try:
        await bot.send_message(chat_id=chat_id, text=caption)
    except Exception:
        pass


def _is_bot_owner(user_id):
    try:
        return int(user_id) in BOT_OWNER_IDS
    except (TypeError, ValueError):
        return False


_OWNER_IDENTITIES = {}

async def _refresh_owner_identities(bot):
    # Only query already trusted numeric IDs; names never authorize access.
    for uid in BOT_OWNER_IDS:
        try:
            chat = await bot.get_chat(uid)
            if int(chat.id) != uid:
                continue
            name = getattr(chat, "full_name", None) or getattr(chat, "first_name", None) or ""
            _OWNER_IDENTITIES[uid] = (str(name), str(getattr(chat, "username", "") or ""))
        except Exception:
            continue


def _owner_display_role(uid):
    return {1543083749: "مالك النظام", 7300565709: "مدير النظام"}.get(int(uid or 0), "")


def _admin_delegates():
    value = global_settings.get("admin_access_delegates", {})
    return value if isinstance(value, dict) else {}


async def _is_current_group_admin(bot, uid):
    for cid, chat in list(known_chats.items()):
        if chat.get("type") not in ("group", "supergroup"):
            continue
        try:
            if (await bot.get_chat_member(cid, uid)).status in (
                "administrator",
                "creator",
            ):
                return True
        except Exception:
            continue
    return False


def _has_active_admin_delegate(uid):
    try:
        record = _admin_delegates().get(str(int(uid)))
    except (TypeError, ValueError):
        return False
    return isinstance(record, dict) and record.get("active") is True


async def _can_use_admin_panel(bot, uid, *, enter=False):
    # Security-panel grants NEVER imply admin-panel access. Only the two system
    # principals or an explicit, separately persisted admin_access_delegates
    # grant may enter the administration panel.
    if _is_bot_owner(uid):
        if enter:
            _ADMIN_PANEL_SESSIONS[uid] = time.monotonic() + 3600
        return True
    _ADMIN_PANEL_SESSIONS.pop(uid, None)
    return False


def _admin_access_keyboard(page=0):
    entries = [
        (int(uid), rec)
        for uid, rec in _admin_delegates().items()
        if str(uid).isdigit() and isinstance(rec, dict) and rec.get("active") is True
    ]
    entries.sort()
    page = max(0, min(page, max(0, (len(entries) - 1) // 10)))
    rows = [
        [InlineKeyboardButton("منح صلاحية الدخول", callback_data="panel:access:grant")]
    ]
    names = _permissions_user_names()
    for uid, _ in entries[page * 10 : page * 10 + 10]:
        rows.append(
            [
                InlineKeyboardButton(
                    "سحب: " + _permissions_user_label(uid, names),
                    callback_data=f"panel:access:revoke:{uid}",
                ),
                InlineKeyboardButton("نطاق الحماية", callback_data=f"protect:access:user:{uid}:0")
            ]
        )
    navigation = []
    if page:
        navigation.append(
            InlineKeyboardButton("◀️", callback_data=f"panel:access:list:{page - 1}")
        )
    if (page + 1) * 10 < len(entries):
        navigation.append(
            InlineKeyboardButton("▶️", callback_data=f"panel:access:list:{page + 1}")
        )
    if navigation:
        rows.append(navigation)
    rows.append([InlineKeyboardButton("رجوع", callback_data="panel:back")])
    return InlineKeyboardMarkup(rows)


async def _admin_access_input(update, context):
    uid = update.effective_user.id
    if (
        uid not in _ADMIN_ACCESS_PENDING
        or update.effective_chat.type != ChatType.PRIVATE
    ):
        return False
    if not _is_bot_owner(uid):
        _ADMIN_ACCESS_PENDING.discard(uid)
        return True
    # A publishing session always owns its own input.
    if uid in sessions:
        _ADMIN_ACCESS_PENDING.discard(uid)
        return False
    text = (getattr(update.effective_message, "text", None) or "").strip()
    if text in ("إلغاء", "رجوع"):
        _ADMIN_ACCESS_PENDING.discard(uid)
        await update.effective_message.reply_text("أُلغي منح التفويض.")
        return True
    if not text.isascii() or not text.isdigit() or int(text) <= 0:
        await update.effective_message.reply_text(
            "أرسل Telegram User ID موجبًا، أو إلغاء."
        )
        return True
    target = int(text)
    if _is_bot_owner(target):
        await update.effective_message.reply_text(
            "هذا المستخدم من أصحاب الصلاحية العليا بالفعل."
        )
        return True
    if not await _is_current_group_admin(context.bot, target):
        await update.effective_message.reply_text(
            "لم يُثبت أنه مشرف حالي بمجموعة يعمل بها البوت؛ لم يُمنح التفويض."
        )
        return True
    updated = copy.deepcopy(_admin_delegates())
    updated[str(target)] = {
        "active": True,
        "protection_central": False,
        "revision": secrets.token_hex(12),
        "granted_by": uid,
        "granted_at": time.time(),
    }
    if await _commit_admin_change(
        context,
        update.effective_message,
        global_settings,
        admin_access_delegates=updated,
    ):
        _ADMIN_PANEL_SESSIONS.pop(target, None)
        _ADMIN_ACCESS_PENDING.discard(uid)
        await update.effective_message.reply_text(
            "تم منح صلاحية لوحة الإدارة وحفظها بشكل مستقل عن صلاحيات اللوحة الأمنية."
        )
        try:
            role_link = protection.account_link(target, role=True)
            actor_link = protection.account_link(uid, role=True)
            live_scope = await protection.console.allowed(context.bot, target, "live")
            rows = [[InlineKeyboardButton("🛡️ فتح اللوحة الأمنية", callback_data="protect:live:invite")]] if live_scope else []
            await context.bot.send_message(
                chat_id=target, parse_mode="HTML",
                text=("🛡️ <b>OK | مركز إدارة النشر وحماية المحتوى</b>\n━━━━━━━━━━━━\n"
                      "<b>تم منح صلاحية لوحة الإدارة</b>\n" + role_link +
                      "\nبقرار من: " + actor_link +
                      "\n\nهذه الصلاحية مستقلة عن صلاحيات اللوحة الأمنية."),
                reply_markup=InlineKeyboardMarkup(rows) if rows else None)
        except Exception as exc:
            logger.warning("admin_delegate_notice_failed type=%s", type(exc).__name__)
    return True


async def _handle_admin_access(query, context, data):
    user_id = query.from_user.id
    if not _is_bot_owner(query.from_user.id):
        return
    if data == "panel:access:grant":
        if query.from_user.id in sessions:
            await query.message.reply_text("أنهِ جلسة النشر قبل إدخال معرّف التفويض.")
            return
        context.user_data.pop("permission_search_pending", None)
        panel_state.pop(user_id, None)
        _ADMIN_ACCESS_PENDING.add(query.from_user.id)
        await query.message.reply_text("أرسل Telegram User ID للمشرف، أو إلغاء.")
        return
    _ADMIN_ACCESS_PENDING.discard(query.from_user.id)
    if data.startswith("panel:access:revoke:"):
        target = int(data.rsplit(":", 1)[1])
        if _is_bot_owner(target):
            return
        updated = copy.deepcopy(_admin_delegates())
        if str(target) not in updated:
            return
        updated[str(target)]["active"] = False
        updated[str(target)]["revision"] = secrets.token_hex(12)
        updated[str(target)]["revoked_by"] = query.from_user.id
        updated[str(target)]["revoked_at"] = time.time()
        # Invalidate old callbacks/input immediately, before checkpoint waits.
        _ADMIN_PANEL_SESSIONS.pop(target, None)
        await protection.console.remove_panel(context.bot, target, workspace=True)
        panel_state.pop(target, None)
        if not await _commit_admin_change(
            context,
            query.message,
            global_settings,
            actor_id=user_id,
            admin_access_delegates=updated,
        ):
            return
        try:
            await context.bot.send_message(
                chat_id=target, parse_mode="HTML",
                text=("🛡️ <b>OK | مركز إدارة النشر وحماية المحتوى</b>\n━━━━━━━━━━━━\n"
                      "<b>إنهاء صلاحية لوحة الإدارة</b>\n" + protection.account_link(target, role=True) +
                      "\nبقرار من: " + protection.account_link(user_id, role=True) +
                      "\n\nتم إنهاء صلاحية الدخول إلى لوحة الإدارة، دون تغيير أي صلاحيات أمنية مستقلة."))
        except Exception as exc:
            logger.warning("admin_delegate_revoke_notice_failed type=%s", type(exc).__name__)
    page = int(data.rsplit(":", 1)[1]) if data.startswith("panel:access:list:") else 0
    await _panel_replace(
        query,
        "إدارة صلاحيات الدخول — التفويض لا يمنح صلاحيات مجموعة ولا يعدّل النشر.",
        reply_markup=_admin_access_keyboard(page),
    )


def _release_locked():
    return _TRANSFER_PREPARING or bool(global_settings.get("release_lock", False))


def _remember_campaign_access(campaign_id, owner_id, manager_id=None):
    record = campaign_access.setdefault(
        int(campaign_id), {"owner_id": int(owner_id), "manager_ids": []}
    )
    if record["owner_id"] != int(owner_id):
        raise ValueError("Conflicting campaign ownership")
    if manager_id is not None and int(manager_id) not in record["manager_ids"]:
        record["manager_ids"].append(int(manager_id))


def _can_manage_campaign(user_id, campaign_id):
    if _is_bot_owner(user_id):
        return True
    record = campaign_access.get(campaign_id, {})
    if user_id == record.get("owner_id") or user_id in record.get("manager_ids", []):
        return True
    # Legacy snapshots may prove ownership through an active job/session. Do not
    # infer ownership from a voter ID, a callback argument or a group-admin cache.
    for rec in active_rebroadcasts.values():
        payload = rec["payload"]
        if (
            payload.get("campaign_id") == campaign_id
            and payload.get("owner_id") == user_id
        ):
            return True
    return any(
        sess.campaign_id == campaign_id
        and (uid == user_id or sess.granted_by == user_id)
        for uid, sess in sessions.items()
    )


def _capture_live_schedule_deadlines():
    """Use a real queue deadline only; never derive a legacy time from interval."""
    jq = application.job_queue
    if jq is None:
        return
    for name, rec in active_rebroadcasts.items():
        if "next_run_at" in rec or rec.get("in_flight"):
            continue
        jobs = list(jq.get_jobs_by_name(name))
        if len(jobs) != 1:
            continue
        deadline = getattr(jobs[0], "next_t", None)
        if isinstance(deadline, datetime):
            rec["next_run_at"] = _schedule_timestamp(deadline)
            if rec.get("recovery_issue") == "missing_deadline":
                rec.pop("recovery_issue")


def _backup_description(description, file_id, meta, message_id):
    # Preserve group text; do not truncate either the file ID or existing text.
    original = re.sub(
        r"(?m)^(?:LAST_BACKUP_FILE_ID|BACKUP_STATE)=[^\n]*\n?", "", description or ""
    ).strip()
    pointer = f"LAST_BACKUP_FILE_ID={file_id}\nBACKUP_STATE={meta['lineage']}:{meta['revision']}:{message_id}"
    result = f"{original}\n{pointer}".strip()
    return result if len(result) <= 255 else None


def _release_snapshot_issues(*, require_lock=True):
    issues = []
    if require_lock and not _release_locked():
        issues.append("قفل التحويل غير فعال")
    if _PUBLISHING_USERS:
        issues.append(f"عمليات نشر جارية: {len(_PUBLISHING_USERS)}")
    if _RUNNING_REBROADCASTS:
        issues.append(f"عمليات إعادة نشر جارية: {len(_RUNNING_REBROADCASTS)}")
    publishing = sum(sess.stage == "publishing" for sess in sessions.values())
    if publishing:
        issues.append(f"جلسات نشر غير محسومة: {publishing}")
    missing = sorted(_RELEASE_REQUIRED_BUCKETS.intersection(_STATE_META.get("legacy_missing_buckets", [])))
    if missing:
        issues.append("أقسام مفقودة من الحالة القديمة: " + ", ".join(missing))
    for name, rec in active_rebroadcasts.items():
        problems = []
        if "next_run_at" not in rec:
            problems.append("موعد التشغيل التالي غير محفوظ")
        if rec.get("in_flight"):
            problems.append("إرسال غير محسوم")
        if rec.get("recovery_issue"):
            problems.append("مشكلة استعادة: " + str(rec["recovery_issue"]))
        if problems:
            issues.append(str(name) + ": " + "، ".join(problems))
    return issues


def _release_snapshot_ready():
    return not _release_snapshot_issues()


def _next_riyadh_backup_check(now=None):
    current = datetime.fromtimestamp(time.time() if now is None else now, KSA_TZ)
    target = current.replace(hour=3, minute=0, second=0, microsecond=0)
    if target <= current:
        target += timedelta(days=1)
    return target.timestamp()


def _request_remote_checkpoint():
    """Coalesce diskless changes into the SAME one-shot backup job; no polling."""
    global _REMOTE_ARM_PENDING
    if (
        _REMOTE_CHECKPOINT_DEFERRED.get()
        or not TELEGRAM_REMOTE_PERSISTENCE
        or not _STARTED
        or _REMOTE_ARM_PENDING
        or _BACKUP_LOCK.locked()
        or not TG_BACKUP_CHAT_ID
    ):
        return
    tracker = _backup_tracking()
    if (
        not tracker.get("dirty")
        or tracker.get("retry_at") is not None
        or int(tracker.get("attempts", 0)) > len(_BACKUP_RETRY_DELAYS)
    ):
        return
    if _BACKUP_CHECK_JOB is not None and _BACKUP_CHECK_JOB.data.get("kind") in ("change", "protection"):
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    # All non-critical persistent mutations use the same bounded coalescing
    # window.  Previously ordinary saves armed an upload after two seconds,
    # defeating protection batching and producing one backup for each small
    # state change during busy publishing/moderation bursts.  Critical callers
    # (for example publication intent) explicitly await _confirm_remote_state
    # and are therefore still checkpointed before any Telegram send.
    delay = PROTECTION_CHECKPOINT_COALESCE_SECONDS
    tracker.setdefault("remote_at", time.time() + delay)
    if _REMOTE_CHECKPOINT_REASON.get() == "protection":
        tracker["remote_kind"] = "protection"
    _REMOTE_ARM_PENDING = True

    def arm():
        global _REMOTE_ARM_PENDING
        try:
            if _STARTED:
                _install_backup_check(application)
        except Exception:
            logger.error(
                "Remote checkpoint could not be scheduled; state remains dirty"
            )
        finally:
            _REMOTE_ARM_PENDING = False

    loop.call_soon(arm)


async def _confirm_remote_state(bot):
    """Acknowledge critical diskless mutations only after the existing backup succeeds."""
    if not TELEGRAM_REMOTE_PERSISTENCE:
        return True
    # Capture the exact durable state required by the caller.  A successful
    # return from backup_to_tg can mean "unchanged, already backed up"; only
    # treat that as confirmation when the remote head is at least this state.
    expected = build_persist_snapshot()["_state_meta"]
    tracker = _backup_tracking()
    if (
        int(tracker.get("attempts", 0)) > len(_BACKUP_RETRY_DELAYS)
        or tracker.get("retry_at", 0) > time.time()
    ):
        return False
    ok = await backup_to_tg(bot, reason="automatic")
    if not ok and _STARTED and _backup_tracking().get("retry_at") is None:
        _schedule_backup_failure(application)
        return False
    if not ok:
        return False
    confirmed = _backup_tracking()
    return bool(
        confirmed.get("last_success_lineage") == expected.get("lineage")
        and int(confirmed.get("last_success_revision", -1))
        >= int(expected.get("revision", 0))
    )


def _install_backup_check(app_or_ctx, *, next_daily=False):
    """One daily check OR one bounded retry in the existing JobQueue."""
    global _BACKUP_CHECK_JOB
    if not TG_BACKUP_CHAT_ID:
        return
    jq = getattr(app_or_ctx, "job_queue", None)
    if jq is None and hasattr(app_or_ctx, "application"):
        jq = app_or_ctx.application.job_queue
    if jq is None:
        raise RuntimeError("JobQueue is required for the daily backup check")
    tracker = _backup_tracking()
    now = time.time()
    if next_daily:
        tracker.pop("retry_at", None)
        tracker.pop("remote_at", None)
        deadline, kind = _next_riyadh_backup_check(now), "daily"
    elif tracker.get("retry_at") is not None:
        deadline, kind = _schedule_timestamp(tracker["retry_at"]), "retry"
    elif tracker.get("next_check_at") is not None:
        deadline = _schedule_timestamp(tracker["next_check_at"])
        kind = tracker.get("next_check_kind", "daily")
        if kind not in ("daily", "change", "protection", "retry"): 
            kind = "daily"
    else:
        deadline, kind = _next_riyadh_backup_check(now), "daily"
    if (
        TELEGRAM_REMOTE_PERSISTENCE
        and tracker.get("dirty")
        and tracker.get("retry_at") is None
        and int(tracker.get("attempts", 0)) <= len(_BACKUP_RETRY_DELAYS)
    ):
        remote_at = tracker.setdefault("remote_at", now + PROTECTION_CHECKPOINT_COALESCE_SECONDS)
        if remote_at < deadline:
            deadline, kind = remote_at, tracker.pop("remote_kind", "change")
    existing = list(jq.get_jobs_by_name("telegram_backup_check"))
    if (
        len(existing) == 1
        and existing[0] is _BACKUP_CHECK_JOB
        and existing[0].data.get("scheduled_for") == deadline
        and existing[0].data.get("kind") == kind
    ):
        return
    for job in existing:
        job.schedule_removal()
    tracker["next_check_at"] = deadline
    tracker["next_check_kind"] = kind
    if not save_state(sync=True, remote=False):
        raise RuntimeError("Backup check/retry deadline could not be persisted")
    _BACKUP_CHECK_JOB = jq.run_once(
        _backup_check_job,
        when=max(0.1, deadline - now),
        data={"scheduled_for": deadline, "kind": kind},
        name="telegram_backup_check",
        job_kwargs={"misfire_grace_time": None},
    )


async def _backup_check_job(ctx):
    global _BACKUP_CHECK_JOB
    if ctx.job is not _BACKUP_CHECK_JOB:
        return
    _BACKUP_CHECK_JOB = None
    tracker = _backup_tracking()
    if ctx.job.data["kind"] == "daily":
        tracker["attempts"] = 0
        tracker["full_due"] = True
    tracker["last_check_at"] = time.time()
    build_persist_snapshot()  # Refresh dirty state across ALL campaigns, not just active jobs.
    if not _backup_tracking().get("dirty", True) and not tracker.get("full_due"):
        _install_backup_check(ctx, next_daily=True)
        return
    retry_reason = tracker.get("retry_backup_reason")
    reason = (
        "protection"
        if ctx.job.data["kind"] == "protection" or retry_reason == "protection"
        else "automatic"
    )
    if _release_locked() and not _release_snapshot_ready():
        ok = False
    else:
        ok = await backup_to_tg(ctx.bot, reason=reason)
    if ok:
        tracker.pop("retry_backup_reason", None)
        _install_backup_check(ctx, next_daily=True)
        return
    if reason == "protection":
        tracker["retry_backup_reason"] = "protection"
    _schedule_backup_failure(ctx)


def _schedule_backup_failure(app_or_ctx):
    tracker = _backup_tracking()
    attempts = int(tracker.get("attempts", 0)) + 1
    tracker["attempts"] = attempts
    if attempts <= len(_BACKUP_RETRY_DELAYS):
        tracker["retry_at"] = time.time() + _BACKUP_RETRY_DELAYS[attempts - 1]
        _install_backup_check(app_or_ctx)
    else:
        # Three additional attempts maximum. Remain dirty until the next daily
        # check or a successful manual backup; no continuous polling is added.
        _install_backup_check(app_or_ctx, next_daily=True)


async def _verify_legacy_release_buckets(bot):
    """Attest the CURRENT complete state against a verified Telegram backup.

    A legacy missing-bucket marker records an old import deficiency; it does
    not prove that the current bucket is absent.  Conversely, a generated
    current bucket is not evidence of recovering lost historical contents.
    Only a remote, integrity-checked, same-bot, same-lineage backup with byte-
    equivalent bucket values can attest present-day continuity.  Preserve the
    original legacy warning permanently for historical transparency.
    """
    missing = set(_STATE_META.get("legacy_missing_buckets", []))
    required = missing.intersection(_RELEASE_REQUIRED_BUCKETS)
    if not required or not TG_BACKUP_CHAT_ID:
        return
    chat = await bot.get_chat(TG_BACKUP_CHAT_ID)
    pinned = getattr(chat, "pinned_message", None)
    doc = getattr(pinned, "document", None)
    refs = {getattr(doc, "file_id", None)}
    match = re.search(r"LAST_BACKUP_FILE_ID=([^\s]+)", getattr(chat, "description", "") or "")
    if match:
        refs.add(match[1])
    refs.discard(None)
    bot_id = (await bot.get_me()).id
    proven = set()
    evidence = {}
    for fid in refs:
        try:
            raw = await _download_file_bytes(bot, fid)
            data = json.loads(raw.decode("utf-8"))
            data = await state_files.hydrate(
                data, lambda f: _download_file_bytes(bot, f), _DOMAIN_CACHE
            )
            # Verify full backup digest and EVERY declared persisted bucket;
            # do not accept an incomplete or self-generated empty placeholder.
            _, _, meta = _stage_persist_snapshot(data, verify_metadata=True)
            if (not meta or meta.get("bot_id") != bot_id
                    or meta.get("lineage") != _STATE_META.get("lineage")
                    or meta.get("revision", 0) > _STATE_META.get("revision", 0)):
                continue
            matched = set()
            for bucket in required:
                if bucket not in data:
                    continue
                current = globals()[bucket]
                if bucket in _TUPLEKEY_BUCKETS:
                    current = _pack_tuple_keys(current, name=bucket)
                if _walk_to_jsonable(current) == data[bucket]:
                    matched.add(bucket)
            proven.update(matched)
            for bucket in matched:
                evidence[bucket] = {
                    "sha256": meta["sha256"],
                    "revision": meta["revision"],
                    "verified_at": datetime.now(timezone.utc).isoformat(),
                    "kind": "current_state_remote_attestation_not_legacy_recovery",
                }
        except Exception:
            logger.warning("Legacy release remote attestation failed", exc_info=True)
    if proven:
        previous_meta = copy.deepcopy(_STATE_META)
        # Historical warning is retained even when the CURRENT state is
        # remotely attested.  Never claim forgotten grants were recovered.
        original = set(_STATE_META.get("legacy_missing_original", [])) | missing
        _STATE_META["legacy_missing_original"] = sorted(original)
        attested = copy.deepcopy(_STATE_META.get("legacy_current_attestation", {}))
        attested.update(evidence)
        _STATE_META["legacy_current_attestation"] = attested
        _STATE_META["legacy_missing_buckets"] = sorted(missing - proven)
        if not save_state(sync=True, remote=False):
            _STATE_META.clear()
            _STATE_META.update(previous_meta)
            raise RuntimeError("Verified remote attestation could not be persisted")
        logger.info(
            "release_legacy_attested current=%s unresolved=%s; historical_missing_retained=True",
            sorted(proven), sorted(missing - proven),
        )
    if required - proven:
        logger.warning("release_legacy_unresolved buckets=%s", sorted(required - proven))


async def _prepare_release_backup(bot):
    global _TRANSFER_PREPARING, _LAST_RELEASE_RESULT
    if _TRANSFER_PREPARING:
        _LAST_RELEASE_RESULT = {"message": "يوجد تحضير تحويل جارٍ؛ لم تبدأ محاولة ثانية."}
        return False
    previous_present = "release_lock" in global_settings
    previous = global_settings.get("release_lock", False)
    committed = waited = False
    _LAST_RELEASE_RESULT = {}
    def fail(message):
        _LAST_RELEASE_RESULT["message"] = message
        logger.warning("release_prepare failed=%s committed=%s previous_lock=%s", message, committed, bool(previous))
        return False
    _TRANSFER_PREPARING = True
    try:
        _capture_live_schedule_deadlines()
        # Already authorized sends finish before the frozen snapshot. Never
        # cancel them or mark a partially delivered campaign as completed.
        limit = time.monotonic() + 30
        while _PUBLISHING_USERS or _RUNNING_REBROADCASTS:
            waited = True
            if time.monotonic() >= limit:
                return fail("انتهت مهلة انتظار العمليات: " + "؛ ".join(_release_snapshot_issues(require_lock=False)))
            await asyncio.sleep(0.05)
        if _RELEASE_REQUIRED_BUCKETS.intersection(_STATE_META.get("legacy_missing_buckets", [])):
            try:
                await _verify_legacy_release_buckets(bot)
            except Exception:
                logger.warning("Legacy release verification failed", exc_info=True)
        issues = _release_snapshot_issues(require_lock=False)
        if issues:
            if _RELEASE_REQUIRED_BUCKETS.intersection(_STATE_META.get("legacy_missing_buckets", [])):
                issues.append("يلزم توفير نسخة حالة موثوقة تحتوي الأقسام الناقصة؛ لم تُستبدل الصلاحيات أو المعرفة ولم يُتجاوز فحص السلامة")
            return fail("؛ ".join(issues))
        global_settings["release_lock"] = True
        try:
            saved = save_state(sync=True)
        except Exception:
            saved = False
        if not saved:
            if previous_present:
                global_settings["release_lock"] = previous
            else:
                global_settings.pop("release_lock", None)
            try:
                rolled_back = save_state(sync=True)
            except Exception:
                rolled_back = False
            if not rolled_back:
                global_settings["release_lock"] = True
                try:
                    save_state(sync=True)
                except Exception:
                    logger.error("release_prepare rollback and lock persistence unconfirmed")
                return fail("فشل حفظ القفل، ولم يتأكد حفظ التراجع؛ لا يمكن فك القفل بأمان.")
            return fail("فشل الحفظ المحلي لقفل التحويل؛ حُفظت حالة القفل السابقة ولم يبدأ رفع التحويل.")
        committed = True
        for name in list(active_rebroadcasts):
            for job in application.job_queue.get_jobs_by_name(name):
                job.schedule_removal()
        _REBROADCAST_JOBS.clear()
        if await backup_to_tg(bot, reason="release"):
            return True
        result = _LAST_BACKUP_RESULT
        reasons = {"backup_group_unset": "مجموعة النسخ غير مهيأة",
                   "upload_outcome_uncertain": "نتيجة رفع سابق غير مؤكدة؛ يلزم التحقق من مرجعه",
                   "reference_publication_failed": "رُفع الملف لكن تعذر نشر مرجعه بالتثبيت أو الوصف",
                   "final_commit_failed": "تأكد المرجع لكن فشل حفظ تأكيد النسخة محلياً"}
        reason = reasons.get(result.get("reason"), "تعذر إكمال النسخة")
        stages = {"local_commit": "حفظ الحالة محلياً", "get_backup_chat": "قراءة مجموعة النسخ",
                  "prepare_document": "إعداد ملف النسخة", "persist_upload_intent": "حفظ نية الرفع",
                  "upload_document": "رفع الملف", "persist_uploaded_reference": "حفظ معرّف الملف المرفوع",
                  "publish_reference": "تثبيت النسخة أو تحديث وصف المجموعة", "persist_confirmation": "حفظ تأكيد النسخة"}
        if result.get("description_fits") is False:
            reason += "؛ وصف المجموعة مع المرجع يتجاوز حد Telegram البالغ 255 محرفاً"
        return fail(reason + f"؛ المرحلة: {stages.get(result.get('stage'), 'غير متاحة')}؛ نوع الخطأ: {result.get('error_type', 'غير متاح')}.")
    except Exception as exc:
        return fail(f"تعذر {'استكمال التحويل بعد اعتماد القفل' if committed else 'التحضير قبل اعتماد القفل'} ({type(exc).__name__}).")
    finally:
        _TRANSFER_PREPARING = False
        if waited and not committed and not previous and not global_settings.get("release_lock"):
            try:
                _restore_rebroadcasts(application)
            except Exception as exc:
                global_settings["release_lock"] = True
                _LAST_RELEASE_RESULT["message"] = f"تعذر تأكيد استعادة المهام ({type(exc).__name__})؛ أُبقي القفل للتحقق."
                save_state(sync=True)


async def _resume_after_release():
    previous = global_settings.get("release_lock", False)
    global_settings["release_lock"] = False
    if not save_state(sync=True):
        global_settings["release_lock"] = previous
        raise RuntimeError("Resume was not persisted; release lock retained")
    _restore_rebroadcasts(application)
    await protection.restore_configured_protection(application.bot)


async def _find_referenced_upload(bot, chat, intent):
    """Resolve an uncertain upload only through the existing backup references."""
    references = []
    pinned = getattr(chat, "pinned_message", None)
    document = getattr(pinned, "document", None) if pinned else None
    if document and getattr(document, "file_id", None):
        references.append((document.file_id, pinned.message_id))
    description = getattr(chat, "description", "") or ""
    head = _backup_head(description)
    match = re.search(r"LAST_BACKUP_FILE_ID=([^\s]+)", description)
    if match and head:
        references.append((match[1], head["message_id"]))
    for file_id, message_id in references:
        try:
            raw = await _download_file_bytes(bot, file_id)
            data = json.loads(raw.decode("utf-8"))
            full_checkpoint = data.get("format") != state_files.FORMAT or all(
                ref.get("depth") == 0 for ref in data.get("domains", {}).values()
            )
            data = await state_files.hydrate(
                data, lambda fid: _download_file_bytes(bot, fid), _DOMAIN_CACHE
            )
            meta = _snapshot_metadata(data, verify=True)
            if (
                meta.get("lineage") == intent["lineage"]
                and meta.get("sha256") == intent["sha256"]
            ):
                return {
                    **intent,
                    "file_id": file_id,
                    "message_id": message_id,
                    "revision": meta["revision"],
                    "bytes": len(raw),
                    "domain_heads": meta.get("backup", {}).get("domain_heads", {}),
                    "full_checkpoint": full_checkpoint,
                }
        except Exception:
            continue
    return None


_DOMAIN_CACHE = {}
_BACKUP_SEND_AT = 0.0


async def _send_checkpoint_document(bot, payload, name, caption):
    """All checkpoint parts share the existing upload lock and a group rate limit."""
    global _BACKUP_SEND_AT
    delay = _BACKUP_SEND_AT - time.monotonic()
    if delay > 0:
        await asyncio.sleep(delay)
    document = io.BytesIO(payload)
    document.name = name
    try:
        # Emergency isolation: checkpoint uploads must not share the live
        # application HTTP connection pool with protection and panel requests.
        # The existing lock, upload intent and retry policy remain unchanged.
        from telegram import Bot
        async with Bot(token=bot.token) as upload_bot:
            return await upload_bot.send_document(
                TG_BACKUP_CHAT_ID,
                document=document,
                caption=caption,
                disable_content_type_detection=True,
                connect_timeout=15, read_timeout=60, write_timeout=90, pool_timeout=15,
            )
    except RetryAfter as exc:
        seconds = exc.retry_after
        seconds = (
            seconds.total_seconds()
            if hasattr(seconds, "total_seconds")
            else float(seconds)
        )
        _BACKUP_SEND_AT = time.monotonic() + max(3.1, seconds)
        logger.warning(
            "\u0645\u0646\u0635\u0629 \u062a\u064a\u0644\u064a\u062c\u0631\u0627\u0645 \u0623\u062e\u0631\u062a \u0627\u0644\u0646\u0633\u062e\u0629 | \u0627\u0646\u062a\u0638\u0627\u0631_retry_after_s=%.1f",
            float(seconds),
        )
        raise  # Existing bounded backup job retries; no second upload worker.
    finally:
        _BACKUP_SEND_AT = max(_BACKUP_SEND_AT, time.monotonic() + 3.1)


async def _upload_protection_archive(bot, payload, digest):
    """Write a separate immutable archive in the existing private backup chat.
    Never pin it or treat it as a checkpoint root. Read back before allowing
    the protection module to replace hot data with its manifest reference.
    """
    if not TG_BACKUP_CHAT_ID or not TELEGRAM_REMOTE_PERSISTENCE:
        raise RuntimeError("Protection archive requires configured Telegram persistence")
    async with _BACKUP_LOCK:
        sent = await _send_checkpoint_document(
            bot, payload, f"ok-auto-archive-{digest[:20]}.json",
            "OK | أرشيف تعلم تلقائي - لا تحذف هذا الملف",
        )
        file_id = sent.document.file_id
        downloaded = await asyncio.wait_for(_download_file_bytes(bot, file_id), timeout=20)
        if len(downloaded) != len(payload) or hashlib.sha256(downloaded).hexdigest() != digest:
            raise ValueError("Protection archive verification failed")
        return {"file_id": file_id, "message_id": sent.message_id}


async def _checkpoint_payload(bot, snapshot, automatic, *, flat=False):
    """Upload one atomic JSON root per confirmed state revision.

    Protection's cold learning pages are separate, individually verified
    documents referenced by the root, never pinned or substituted for it.
    Restore continues to accept historical domain manifests.
    """
    return await asyncio.to_thread(state_files.encode, snapshot), {}, True


async def backup_to_tg(bot, *, reason: str = "manual") -> bool:
    """The sole manual/automatic upload path, with persistent deduplication."""
    global _LAST_BACKUP_RESULT
    backup_started = time.perf_counter()
    if not TG_BACKUP_CHAT_ID:
        _LAST_BACKUP_RESULT = {"ok": False, "reason": "backup_group_unset"}
        return False
    async with _BACKUP_LOCK:
        _LAST_BACKUP_RESULT = {"ok": False}
        stage = "local_commit"
        try:
            _capture_live_schedule_deadlines()
            if not save_state(sync=True):
                raise RuntimeError("Local state commit failed; backup was not sent")
            snap = build_persist_snapshot()
            meta = snap["_state_meta"]
            tracker = _backup_tracking()
            automatic = reason in ("automatic", "protection")
            if (
                automatic
                and meta["meaningful_sha256"]
                == tracker.get("last_success_meaningful_sha256")
                and not tracker.get("full_due")
            ):
                _LAST_BACKUP_RESULT = {
                    "ok": True,
                    "skipped": True,
                    "release_ready": _release_snapshot_ready(),
                }
                return True
            if not automatic:
                # Every explicit request captures a fresh checkpoint, even without votes.
                meta["captured_at"] = datetime.now(timezone.utc).isoformat()
            stage = "get_backup_chat"
            chat = await bot.get_chat(TG_BACKUP_CHAT_ID, read_timeout=45, connect_timeout=15, pool_timeout=15)
            pending = copy.deepcopy(tracker.get("pending_upload", {}))
            intents = [tracker.get("upload_intent", {})] + tracker.get(
                "uncertain_uploads", []
            )
            intent = next(
                (
                    copy.deepcopy(item)
                    for item in intents
                    if item
                    and (
                        item.get("sha256") == meta["sha256"]
                        or (
                            automatic
                            and item.get("meaningful_sha256")
                            == meta["meaningful_sha256"]
                        )
                    )
                ),
                {},
            )
            if (
                intent
                and (
                    intent.get("sha256") == meta["sha256"]
                    or (
                        automatic
                        and intent.get("meaningful_sha256") == meta["meaningful_sha256"]
                    )
                )
            ):
                resolved = await _find_referenced_upload(bot, chat, intent)
                if resolved is None:
                    # An unreferenced upload cannot be discovered via Bot API history.
                    # Retry only through the existing bounded scheduled backoff.
                    if reason not in ("automatic", "protection") or not tracker.get("attempts"):
                        _LAST_BACKUP_RESULT = {"ok": False, "reason": "upload_outcome_uncertain"}
                        return False
                    logger.warning("backup_uncertain_retry revision=%s", meta.get("revision"))
                    pending = {}
                else:
                    pending = resolved
                    _backup_tracking()["pending_upload"] = copy.deepcopy(resolved)
                    _finish_upload_intent(_backup_tracking(), resolved["sha256"])
            if (
                (
                    pending.get("sha256") == meta["sha256"]
                    or (
                        automatic
                        and pending.get("meaningful_sha256")
                        == meta["meaningful_sha256"]
                    )
                )
                and pending.get("lineage") == meta["lineage"]
                and (not tracker.get("full_due") or pending.get("full_checkpoint"))
                and (reason != "release" or pending.get("full_checkpoint"))
            ):
                sent = pending
            else:
                stage = "prepare_document"
                me = await bot.get_me()
                snap["_state_meta"]["bot_id"] = me.id
                payload, domain_heads, full_checkpoint = await _checkpoint_payload(
                    bot, snap, automatic, flat=True
                )
                caption = (
                    f"backup|{meta['captured_at']}|reason:{reason}"
                    f"|state:{meta['lineage']}:{meta['revision']}"
                )
                intent = {
                    "lineage": meta["lineage"],
                    "revision": meta["revision"],
                    "sha256": meta["sha256"],
                    "meaningful_sha256": meta["meaningful_sha256"],
                    "started_at": time.time(),
                }
                _finish_upload_intent(_backup_tracking(), intent["sha256"])
                _backup_tracking()["upload_intent"] = intent
                stage = "persist_upload_intent"
                if not save_state(sync=True):
                    raise RuntimeError("Upload intent could not be persisted")
                try:
                    stage = "upload_document"
                    msg = await _send_checkpoint_document(
                        bot, payload, BACKUP_FILENAME, caption
                    )
                except TelegramError as exc:
                    # Telegram has no upload idempotency key. A lost response
                    # must not cause an automatic identical re-upload.
                    # BadRequest is a NetworkError subclass in PTB 21.6, but
                    # confirms rejection and can be retried after correction.
                    if not isinstance(exc, NetworkError) or isinstance(exc, BadRequest):
                        _backup_tracking().pop("upload_intent", None)
                    save_state(sync=True)
                    raise
                sent = {
                    "file_id": msg.document.file_id,
                    "message_id": msg.message_id,
                    "lineage": meta["lineage"],
                    "revision": meta["revision"],
                    "sha256": meta["sha256"],
                    "meaningful_sha256": meta["meaningful_sha256"],
                    "bytes": len(payload),
                    "domain_heads": domain_heads,
                    "full_checkpoint": full_checkpoint,
                }
                # Retry reference publication for an acknowledged upload instead
                # of uploading identical bytes again after a pin/description failure.
                _backup_tracking()["pending_upload"] = copy.deepcopy(sent)
                _backup_tracking().pop("upload_intent", None)
                stage = "persist_uploaded_reference"
                if not save_state(sync=True):
                    raise RuntimeError("Uploaded document reference was not persisted")
            stage = "publish_reference"
            pinned = described = False
            try:
                pinned = bool(
                    await bot.pin_chat_message(
                        TG_BACKUP_CHAT_ID, sent["message_id"], disable_notification=False, read_timeout=45, connect_timeout=15, pool_timeout=15
                    )
                )
            except TelegramError:
                logger.warning("تعذر تثبيت رسالة النسخة الاحتياطية في مجموعة النسخ")
            description = _backup_description(
                getattr(chat, "description", ""),
                sent["file_id"],
                sent,
                sent["message_id"],
            )
            if description is not None:
                try:
                    described = bool(
                        await bot.set_chat_description(TG_BACKUP_CHAT_ID, description, read_timeout=45, connect_timeout=15, pool_timeout=15)
                    )
                except TelegramError:
                    logger.warning(
                        "Backup uploaded; description reference update failed"
                    )
            ok = pinned or described
            _LAST_BACKUP_RESULT = {
                "ok": ok,
                "pinned": pinned,
                "described": described,
                "bytes": sent["bytes"],
                "message_id": sent["message_id"],
                "revision": sent["revision"],
                "lineage": sent["lineage"],
                "sha256": sent["sha256"],
                "release_locked": _release_locked(),
                "release_ready": _release_snapshot_ready(),
            }
            if not ok:
                _LAST_BACKUP_RESULT.update(reason="reference_publication_failed", stage=stage,
                                           description_fits=description is not None)
                logger.error(
                    "Backup reference did not advance; dirty state and pending upload retained"
                )
                save_state(sync=True)
                if reason != "automatic" and _STARTED:
                    _schedule_backup_failure(application)
                return False
            tracker = _backup_tracking()
            previous = copy.deepcopy(tracker)
            tracker.update(
                {
                    "last_success_full_sha256": sent["sha256"],
                    "last_success_meaningful_sha256": sent["meaningful_sha256"],
                    "last_success_revision": sent["revision"],
                    "last_success_lineage": sent["lineage"],
                    "last_success_message_id": sent["message_id"],
                    "last_success_at": time.time(),
                    "attempts": 0,
                }
            )
            tracker["domain_heads"] = copy.deepcopy(sent.get("domain_heads", {}))
            tracker.pop("domain_staging", None)
            if sent.get("full_checkpoint"):
                tracker.pop("full_due", None)
                tracker["last_full_at"] = time.time()
            tracker.pop("pending_upload", None)
            _finish_upload_intent(tracker, sent["sha256"])
            tracker.pop("retry_at", None)
            # build_persist_snapshot compares the LIVE meaningful digest with the
            # captured digest. Votes accepted during upload therefore stay dirty.
            if not save_state(sync=True):
                tracker.clear()
                tracker.update(previous)
                _LAST_BACKUP_RESULT["ok"] = False
                _LAST_BACKUP_RESULT.update(reason="final_commit_failed", stage="persist_confirmation")
                if reason != "automatic" and _STARTED:
                    _schedule_backup_failure(application)
                return False
            _LAST_BACKUP_RESULT["dirty_after"] = _backup_tracking()["dirty"]
            logger.info(
                "\u062a\u0623\u0643\u064a\u062f \u0646\u0633\u062e\u0629 \u062a\u064a\u0644\u064a\u062c\u0631\u0627\u0645 | \u0627\u0644\u0633\u0628\u0628=%s | \u0627\u0644\u062d\u062c\u0645_bytes=%s | \u0627\u0644\u0645\u062f\u0629_ms=%.1f | \u062a\u063a\u064a\u064a\u0631\u0627\u062a_\u0645\u0639\u0644\u0642\u0629=%s",
                reason,
                sent["bytes"],
                (time.perf_counter() - backup_started) * 1000,
                _backup_tracking().get("dirty", True),
            )
            if globals().get("protection"):
                try:
                    protection.checkpoint_ack(bot, sent["lineage"], sent["revision"])
                except Exception as exc:
                    logger.warning(
                        "تعذر تأكيد حفظ نقطة الاستعادة للحماية (%s)",
                        type(exc).__name__,
                    )
            if _STARTED:
                _install_backup_check(application, next_daily=True)
            return True
        except Exception as exc:
            logger.error(
                "\u0641\u0634\u0644 \u0627\u0644\u0646\u0633\u062e \u0625\u0644\u0649 Telegram | \u0627\u0644\u0633\u0628\u0628=%s | \u0627\u0644\u0645\u062f\u0629_ms=%.1f | \u0628\u0642\u064a\u062a \u0627\u0644\u062a\u063a\u064a\u064a\u0631\u0627\u062a \u0645\u0639\u0644\u0642\u0629",
                type(exc).__name__,
                (time.perf_counter() - backup_started) * 1000,
            )
            _LAST_BACKUP_RESULT["ok"] = False
            _LAST_BACKUP_RESULT.update(reason="backup_exception", stage=stage, error_type=type(exc).__name__)
            logger.warning("backup_failure_stage stage=%s error=%s", stage, type(exc).__name__)
            if reason != "automatic" and _STARTED:
                try:
                    _schedule_backup_failure(application)
                except Exception:
                    logger.error("تعذر جدولة إعادة محاولة النسخ الاحتياطي")
            return False


def _normalized_voters(voters):
    normalized = {}
    for key, value in voters.items():
        try:
            uid = int(str(key).strip())
        except (ValueError, TypeError):
            uid = key  # Preserve unknown legacy metadata instead of deleting it.
        if uid in normalized and normalized[uid] != value:
            raise ValueError("Conflicting stored selections for the same voter")
        normalized[uid] = value
    return normalized


def _repair_campaign_associations(messages, bases, associations, prompts):
    """Fill only associations proved by existing registries; never infer votes."""

    def associate(cid, mid, camp_id):
        old = associations.get((cid, mid))
        if old is not None and old != camp_id:
            raise ValueError("Conflicting message-to-campaign association")
        associations[(cid, mid)] = camp_id

    for (camp_id, cid), mid in bases.items():
        pairs = messages.setdefault(camp_id, [])
        if (cid, mid) not in pairs:
            pairs.insert(0, (cid, mid))
        associate(cid, mid, camp_id)
    for registry in (messages, prompts):
        for camp_id, pairs in registry.items():
            for cid, mid in pairs:
                associate(cid, mid, camp_id)


def _record_campaign_message(sess, chat_id, message_id):
    if sess.campaign_id is None:
        return
    camp_id = sess.campaign_id
    pair = (chat_id, message_id)
    old = message_to_campaign.get(pair)
    if old is not None and old != camp_id:
        raise ValueError("Message is already associated with another campaign")
    campaign_base_msg.setdefault((camp_id, chat_id), message_id)
    pairs = campaign_messages.setdefault(camp_id, [])
    if pair not in pairs:
        pairs.append(pair)
    message_to_campaign[pair] = camp_id
    if not save_state(sync=True):
        raise RuntimeError(
            "Sent message association could not be persisted; further sends stopped"
        )


def _background_task(coroutine, *, service=False):
    task = asyncio.create_task(coroutine)
    _BACKGROUND_TASKS.add(task)
    if service:
        _SERVICE_TASKS.add(task)

    def finished(done):
        _BACKGROUND_TASKS.discard(done)
        _SERVICE_TASKS.discard(done)
        if not done.cancelled() and done.exception() is not None:
            logger.error("Background task failed", exc_info=done.exception())

    task.add_done_callback(finished)
    return task


async def _download_file_bytes(bot, file_id: str) -> bytes:
    file = await bot.get_file(file_id)
    buffer = io.BytesIO()
    try:
        await file.download_to_memory(out=buffer)
        return buffer.getvalue()
    except (AttributeError, NotImplementedError):
        fd, path = tempfile.mkstemp(suffix=".json")
        os.close(fd)
        try:
            await file.download_to_drive(custom_path=path)
            with open(path, "rb") as stream:
                return stream.read()
        finally:
            os.unlink(path)


def _protection_history_preserved(candidate, current):
    """Reject a replacement that drops protection memory or its cold references."""
    old = current.get("global_settings", {}).get("group_protection") or {}
    if not old:
        return True
    new = candidate.get("global_settings", {}).get("group_protection")
    if not isinstance(new, dict):
        return False
    old_knowledge, new_knowledge = old.get("knowledge") or {}, new.get("knowledge") or {}
    records = new.get("record_archives", [])
    automatic = new_knowledge.get("auto_archive_pages", [])
    for previous, following in ((old.get("record_archives", []), records),
                                (old_knowledge.get("auto_archive_pages", []), automatic)):
        refs = {(ref.get("sha256"), ref.get("file_id")): ref for ref in following}
        for ref in previous:
            other = refs.get((ref.get("sha256"), ref.get("file_id")))
            if other is None or any(other.get(key) != value for key, value in ref.items()):
                return False
    def covered(key, hot, index):
        return key in hot or any(f"|{key}|" in ref.get(index, "") for ref in records)
    for kind, index in (("incidents", "ids"), ("models", "model_ids")):
        hot = new.get(kind, {})
        for key, value in old.get(kind, {}).items():
            if not covered(key, hot, index):
                return False
            if kind == "incidents" and key in hot and value.get("decision") and value.get("decision_saved") is not False:
                if hot[key].get("decision") != value["decision"]:
                    return False
    if any(not covered(key, new_knowledge.get("entries", {}), "entry_ids") for key in old_knowledge.get("entries", {})):
        return False
    for key in old_knowledge.get("auto_entries", {}):
        if key not in new_knowledge.get("auto_entries", {}) and not any(f"|{key[:24]}|" in ref.get("keys", "") for ref in automatic):
            return False
    # Archive exceptions and corrections are part of the retained evidence.
    for previous, following in ((old.get("record_overrides", {}), new.get("record_overrides", {})),
                                (old_knowledge.get("auto_archive_overrides", {}), new_knowledge.get("auto_archive_overrides", {}))):
        if any(key not in following for key in previous):
            return False
    return True


def _history_preserved(candidate, current):
    """Preserve identities and unexplained legacy totals through proven changes."""
    if not _protection_history_preserved(candidate, current):
        return False
    for bucket in ("campaign_counters", "reactions_counters"):
        for key, record in current.get(bucket, {}).items():
            other = candidate.get(bucket, {}).get(key)
            if other is None:
                return False
            delta = dict.fromkeys(poll_options.KEYS, 0)
            for uid, choice in record["voters"].items():
                if uid not in other["voters"]:
                    return False
                new_choice = other["voters"][uid]
                if new_choice != choice:
                    old_version = record.get("voter_versions", {}).get(uid, 0)
                    new_version = other.get("voter_versions", {}).get(uid, 0)
                    if (
                        new_version <= old_version
                        or choice not in delta
                        or new_choice not in delta
                    ):
                        return False
                    delta[choice] -= 1
                    delta[new_choice] += 1
            for uid, choice in other["voters"].items():
                if uid not in record["voters"] and choice in delta:
                    delta[choice] += 1
            if any(
                other.get(action, 0) < record.get(action, 0) + delta[action]
                for action in delta
            ):
                return False
    for bucket in ("campaign_base_msg", "message_to_campaign"):
        if any(
            candidate.get(bucket, {}).get(key) != value
            for key, value in current.get(bucket, {}).items()
        ):
            return False
    for bucket in ("campaign_messages", "campaign_prompt_msgs"):
        for key, pairs in current.get(bucket, {}).items():
            if not set(pairs).issubset(set(candidate.get(bucket, {}).get(key, []))):
                return False
    return True


def _backup_head(description):
    match = re.search(
        r"(?:^|\n)BACKUP_STATE=([0-9a-f]+):(\d+):(\d+)(?:$|\n)", description or ""
    )
    return (
        {"lineage": match[1], "revision": int(match[2]), "message_id": int(match[3])}
        if match
        else {}
    )


async def restore_state_from_tg(bot) -> bool:
    """Recover the freshest provable existing reference; never roll newer state back."""
    global _LAST_RESTORE_RESULT
    _LAST_RESTORE_RESULT = {"status": "no_backup"}
    if not TG_BACKUP_CHAT_ID or _STARTED:
        return False
    try:
        chat = await bot.get_chat(TG_BACKUP_CHAT_ID)
    except TelegramError:
        _LAST_RESTORE_RESULT = {"status": "unavailable"}
        logger.warning("\u062a\u0639\u0630\u0631 \u0627\u0644\u0648\u0635\u0648\u0644 \u0625\u0644\u0649 \u0645\u0631\u0627\u062c\u0639 \u0627\u0644\u0646\u0633\u062e \u0627\u0644\u0627\u062d\u062a\u064a\u0627\u0637\u064a \u0641\u064a \u062a\u064a\u0644\u064a\u062c\u0631\u0627\u0645\u061b \u0644\u0645 \u064a\u062a\u0645 \u0627\u0633\u062a\u0628\u062f\u0627\u0644 \u0627\u0644\u062d\u0627\u0644\u0629")
        return False
    references = []
    pinned = getattr(chat, "pinned_message", None)
    doc = getattr(pinned, "document", None) if pinned else None
    if doc and getattr(doc, "file_id", None):
        references.append((doc.file_id, {}))
        marker = re.search(
            r"\|state:([0-9a-f]+):(\d+)", getattr(pinned, "caption", "") or ""
        )
        if marker:
            references[-1] = (
                doc.file_id,
                {"lineage": marker[1], "revision": int(marker[2])},
            )
    description = getattr(chat, "description", "") or ""
    match = re.search(r"LAST_BACKUP_FILE_ID=([^\s]+)", description)
    head = _backup_head(description)
    if match:
        if not any(file_id == match[1] for file_id, _ in references):
            references.append((match[1], head))
        elif head:
            index = next(
                i for i, (file_id, _) in enumerate(references) if file_id == match[1]
            )
            references[index] = (match[1], head)
    candidates, failures = [], []
    for file_id, advertised in references:
        try:
            data = json.loads(
                (await _download_file_bytes(bot, file_id)).decode("utf-8")
            )
            data = await state_files.hydrate(
                data, lambda fid: _download_file_bytes(bot, fid), _DOMAIN_CACHE
            )
            staged, _, meta = _stage_persist_snapshot(data, verify_metadata=True)
            if (
                meta.get("bot_id") is not None
                and meta["bot_id"] != (await bot.get_me()).id
            ):
                raise ValueError("Backup belongs to a different bot")
            if advertised and (
                meta.get("lineage") != advertised["lineage"]
                or meta.get("revision") != advertised["revision"]
            ):
                raise ValueError("Backup reference disagrees with document revision")
            candidates.append({"data": data, "staged": staged, "meta": meta})
        except Exception:
            failures.append(advertised)
            logger.warning(
                "A backup reference failed validation/download; no state discarded"
            )
    if not candidates:
        unresolved_newest = any(
            failed
            and (
                not _HAS_TRUSTED_STATE
                or failed["lineage"] != _STATE_META.get("lineage")
                or failed["revision"] > _STATE_META.get("revision", 0)
            )
            for failed in failures
        )
        _LAST_RESTORE_RESULT = {
            "status": "conflict"
            if unresolved_newest
            else ("invalid" if references else "no_backup")
        }
        return False

    # Within a lineage, revisions are authoritative, not wall-clock timestamps.
    versioned = [candidate for candidate in candidates if candidate["meta"]]
    if versioned:
        lineages = {candidate["meta"]["lineage"] for candidate in versioned}
        if len(lineages) != 1:
            _LAST_RESTORE_RESULT = {
                "status": "conflict",
                "reason": "different_backup_lineages",
            }
            return False
        selected = max(versioned, key=lambda item: item["meta"]["revision"])
        for candidate in versioned:
            if (
                candidate["meta"]["revision"] == selected["meta"]["revision"]
                and candidate["meta"]["sha256"] != selected["meta"]["sha256"]
            ):
                _LAST_RESTORE_RESULT = {
                    "status": "conflict",
                    "reason": "same_revision_different_contents",
                }
                return False
        for candidate in candidates:
            if not _history_preserved(selected["staged"], candidate["staged"]):
                _LAST_RESTORE_RESULT = {
                    "status": "conflict",
                    "reason": "backup_history_would_be_lost",
                }
                return False
    else:
        selected = candidates[0]
        # Unversioned legacy references have no reliable revision ordering.
        if any(candidate["data"] != selected["data"] for candidate in candidates[1:]):
            _LAST_RESTORE_RESULT = {
                "status": "conflict",
                "reason": "ambiguous_legacy_references",
            }
            return False
    meta = selected["meta"]
    for failed in failures:
        if failed and (
            not meta
            or failed["lineage"] != meta["lineage"]
            or failed["revision"] > meta["revision"]
        ):
            _LAST_RESTORE_RESULT = {
                "status": "conflict",
                "reason": "newest_advertised_backup_unavailable",
            }
            return False
    if _HAS_TRUSTED_STATE:
        local = build_persist_snapshot()
        local_meta = local["_state_meta"]
        current = {
            bucket: copy.deepcopy(globals()[bucket]) for bucket in _PERSIST_BUCKETS
        }
        if meta and meta["lineage"] == local_meta["lineage"]:
            if meta["revision"] < local_meta["revision"]:
                if not _history_preserved(current, selected["staged"]):
                    _LAST_RESTORE_RESULT = {
                        "status": "conflict",
                        "reason": "older_reference_contains_unpreserved_history",
                    }
                    return False
                _LAST_RESTORE_RESULT = {
                    "status": "kept_local",
                    "reason": "local_revision_newer",
                }
                return True
            if meta["revision"] == local_meta["revision"]:
                if meta["sha256"] != local_meta["sha256"]:
                    _LAST_RESTORE_RESULT = {
                        "status": "conflict",
                        "reason": "local_revision_conflict",
                    }
                    return False
                _LAST_RESTORE_RESULT = {
                    "status": "kept_local",
                    "reason": "identical_revision",
                }
                return True
            if not _history_preserved(selected["staged"], current):
                _LAST_RESTORE_RESULT = {
                    "status": "conflict",
                    "reason": "newer_backup_drops_history",
                }
                return False
        else:
            _LAST_RESTORE_RESULT = {
                "status": "kept_local",
                "reason": "legacy_or_unrelated_backup_cannot_replace_trusted_state",
                "review_required": _snapshot_digest(selected["data"])
                != local_meta["sha256"],
            }
            return True
    apply_persist_snapshot(selected["data"], verify_metadata=True)
    tracker = _backup_tracking()
    tracker["last_success_full_sha256"] = _snapshot_digest(selected["data"])
    tracker["last_success_meaningful_sha256"] = _meaningful_digest(selected["data"])
    if meta:
        tracker["last_success_lineage"] = meta["lineage"]
        tracker["last_success_revision"] = meta["revision"]
    tracker.pop("domain_staging", None)
    tracker.pop("pending_upload", None)
    _finish_upload_intent(tracker, _snapshot_digest(selected["data"]))
    tracker.pop("retry_at", None)
    tracker["attempts"] = 0
    if not save_state(sync=True):
        _LAST_RESTORE_RESULT = {
            "status": "conflict",
            "reason": "recovered_state_not_durable",
        }
        return False
    _LAST_RESTORE_RESULT = {
        "status": "restored",
        "legacy": not bool(meta),
        "legacy_missing_buckets": _STATE_META.get("legacy_missing_buckets", []),
    }
    logger.info("\u062a\u0645 \u0627\u0633\u062a\u0639\u0627\u062f\u0629 \u0627\u0644\u062d\u0627\u0644\u0629 \u0645\u0646 \u0646\u0633\u062e\u0629 \u0627\u0644\u062a\u064a\u0644\u064a\u062c\u0631\u0627\u0645 \u0628\u0646\u062c\u0627\u062d")
    return True


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    # يسجّل الاستثناء مع الستاك
    logger.exception("Unhandled exception", exc_info=context.error)

    # (اختياري) تنبيه خفيف للمستخدم إن كان في خاص
    try:
        chat = getattr(update, "effective_chat", None)
        if chat and chat.type == ChatType.PRIVATE:
            await context.bot.send_message(
                chat_id=chat.id, text="⚠️ حدث خطأ غير متوقع. تم تسجيله."
            )
    except Exception:
        pass


protection = GroupProtection(globals())
reports = BotReports(globals())
daily_reports = DailyProtectionReports(globals(), protection)



# Support records use the existing durable snapshot, separate from publishing.
def _support_known_accounts():
    accounts = {}
    for members in known_chats_admins.values():
        for uid, name in members.items():
            if str(uid).isdigit() and isinstance(name,str):
                accounts[str(uid)] = {'name':name,'username':''}
    for ticket in global_settings.get('ok_support_tickets',{}).values():
        uid = str(ticket.get('uid',''))
        if uid.isdigit():
            accounts[uid] = {'name':ticket.get('member_name') or accounts.get(uid,{}).get('name',uid),'username':ticket.get('member_username') or ''}
    return accounts

def _support_allowed(uid):
    # System principals and explicitly delegated support staff can manage support.
    # Security-panel delegates remain separate unless they are explicitly added
    # to support staff, preserving the existing privilege boundary.
    return _is_bot_owner(uid) or str(uid) in global_settings.get("ok_support_staff", [])

async def _support_can_decide(bot, uid, ticket, *, accept=False):
    return (uid != ticket.get('uid') and _support_allowed(uid)
            and not _release_locked())


_support_group_notice = {}

async def support_command(update, context):
    msg = update.effective_message
    if update.effective_chat.type != ChatType.PRIVATE:
        now = time.monotonic()
        cid = update.effective_chat.id
        if now - _support_group_notice.get(cid, -1000) < 60:
            return
        if len(_support_group_notice) >= 512:
            _support_group_notice.pop(next(iter(_support_group_notice)))
        _support_group_notice[cid] = now
        me = await context.bot.get_me()
        notice = await msg.reply_text("📨 OK | مركز الدعم التقني", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("الدعم التقني والاعتراض", url=f"https://t.me/{me.username}?start=ok_support")]]))
        async def cleanup():
            await asyncio.sleep(90)
            for m in (msg, notice):
                try: await m.delete()
                except TelegramError: pass
        context.application.create_task(cleanup())
        return
    if _release_locked():
        await msg.reply_text("📨 OK | الخدمة متوقفة مؤقتاً")
        return
    await _support_open(update, context)


def _appeal_records(uid):
    state = protection.state() or {}
    return sorted((r for r in state.get('restrictions', {}).values() if r.get('user_id') == uid and r.get('incident_id')), key=lambda r:r.get('at',0), reverse=True)


def _ticket_number(t):
    tickets=global_settings.get('ok_support_tickets',{})
    if not t.get('number'):
        ordered=sorted(tickets.values(),key=lambda v:v.get('time',0))
        n=max([int(v.get('number',0)) for v in ordered]+[int(global_settings.get('ok_contact_sequence',0))])
        for v in ordered:
            if not v.get('number'):
                n+=1; v['number']=n
        global_settings['ok_contact_sequence']=n
    return str(t.get('number',0)).zfill(4)

async def _appeal_live(bot, r, uid):
    try:
        m=await asyncio.wait_for(bot.get_chat_member(r['chat_id'],uid),timeout=5)
        if m.status=='restricted' and not getattr(m,'can_send_messages',False): return 'قيد نشط'
        if m.status=='kicked': return 'محظور'
        return 'لا يوجد قيد إرسال نشط'
    except Exception: return 'تعذر التحقق'

async def _appeal_details(bot,t):
    state=protection.state() or {}
    i=await protection.records.incident(bot,t['incident_id'],activate=False) or {}
    sample=(protection.incident_sample(i) if i.get('proof') else None) or {}
    live=await _appeal_live(bot,t,t['uid'])
    name=i.get('sender_name') or t.get('member_name') or 'الاسم غير محفوظ'
    actor_id, actor = protection.incident_actor(i, execution=True)
    actor_link = protection.account_link(actor_id, actor, role=True)
    account=t.get('member_username')
    account_url='https://t.me/'+account if account else 'tg://user?id='+str(t['uid'])
    evidence=(sample.get('text') or sample.get('analysis_text') or 'المحتوى غير متاح في السجل')[:1100]
    evidence='\n'.join(x.strip() for x in evidence.splitlines() if x.strip())
    history=[v for v in state.get('incidents',{}).values() if v.get('user_id')==t['uid']]
    confirmed=sum(v.get('decision')=='violation' and v.get('corrected_decision')!='safe' for v in history)
    pending=sum(v.get('status')=='pending_review' for v in history)
    appeals=sum(v.get('uid')==t['uid'] and v.get('incident_id') and v is not t for v in global_settings.get('ok_support_tickets',{}).values())
    e=html.escape
    return (f"👤 العضو: <a href=\"{e(account_url,quote=True)}\">{e(str(name))}</a>\n"
            f"👥 المجموعة: {e(str(protection.group_title(t.get('chat_id'))))}\n"
            f"📅 الإجراء: {e(protection.saudi_time(t.get('restriction_at',0)))}\n"
            f"👮 المنفذ: {actor_link}\n🚨 السبب: {e(decision_explanation(t.get('reason','')))}\n"
            f"🔒 الحالة الحالية: {live}\n\n📎 المحتوى المحفوظ:\n<blockquote>{e(evidence)}</blockquote>\n"
            f"📊 السجل المحلي: {confirmed} مخالفة مؤكدة، {pending} قيد المراجعة، {appeals} اعتراض سابق\n"
            f"📝 سبب الاعتراض:\n<blockquote>{e(t['body'][:500])}</blockquote>")

async def _support_member_history(bot, t):
    state = protection.state() or {}
    rows = [v for v in state.get("incidents", {}).values() if v.get("user_id") == t.get("uid")]
    rows.sort(key=lambda v: max(v.get("at",0) or 0, v.get("decided_at",0) or 0), reverse=True)
    if not rows:
        return "📚 لا توجد مخالفات محفوظة لهذا العضو في السجل الحالي."
    lines = [f"📚 سجل العضو | آخر {min(20,len(rows))} حالات"]
    for item in rows[:20]:
        stamp = protection.saudi_time(item.get("at") or item.get("decided_at") or 0)
        verdict = "مخالفة مؤكدة" if item.get("decision") == "violation" and item.get("corrected_decision") != "safe" else "سليمة" if item.get("corrected_decision") == "safe" or item.get("decision") == "safe" else "قيد المراجعة"
        lines.append(f"• {stamp} | {protection.group_title(item.get('chat_id'))} | {verdict}")
    return "\n".join(lines)

async def _support_incident_record(bot, t):
    iid=t.get("incident_id")
    if not iid:
        return "🚨 لا توجد مخالفة مرتبطة مباشرة بهذا الطلب."
    item=await protection.records.incident(bot,iid,activate=False) or {}
    sample=(protection.incident_sample(item) if item.get("proof") else None) or {}
    text=(sample.get("text") or sample.get("analysis_text") or "المحتوى غير متاح")[:1200]
    return (f"🚨 المخالفة المرتبطة\n👤 {item.get('sender_name') or t.get('member_name') or 'غير متاح'}\n"
            f"👥 {protection.group_title(item.get('chat_id') or t.get('chat_id'))}\n"
            f"📅 {protection.saudi_time(item.get('at') or t.get('restriction_at') or 0)}\n"
            f"📌 {decision_explanation(item.get('reason') or t.get('reason') or '')}\n\n📝 نص الرسالة:\n{text}")

# Support UI: private chat only; every ticket action rechecks authorization.
def _support_lang(uid):
    return global_settings.get('ok_support_languages', {}).get(str(uid), 'ar')

_SUPPORT_TRANSLATIONS = {'How can we help?': {'zh': '我们能如何帮助您？', 'ru': 'Чем можем помочь?'}, '➕ New request': {'zh': '➕ 新请求', 'ru': '➕ Новый запрос'}, '📂 My requests': {'zh': '📂 我的请求', 'ru': '📂 Мои запросы'}, 'Manage contact & appeals': {'zh': '管理支持请求和申诉', 'ru': 'Управление запросами и апелляциями'}, '🔐 Support access': {'zh': '🔐 支持权限', 'ru': '🔐 Доступ к поддержке'}, 'Request update: ': {'zh': '请求更新：', 'ru': 'Обновление запроса: '}, 'View request': {'zh': '查看请求', 'ru': 'Открыть запрос'}, '↩ Home': {'zh': '↩ 首页', 'ru': '↩ Главная'}, 'Temporarily unavailable': {'zh': '暂时不可用', 'ru': 'Временно недоступно'}, 'Appeal': {'zh': '申诉', 'ru': 'Апелляция'}, 'Access': {'zh': '权限', 'ru': 'Доступ'}, 'Technical issue': {'zh': '技术问题', 'ru': 'Техническая проблема'}, 'Suggestion': {'zh': '建议', 'ru': 'Предложение'}, 'Choose request type': {'zh': '选择请求类型', 'ru': 'Выберите тип запроса'}, 'Select restriction': {'zh': '选择限制措施', 'ru': 'Выберите ограничение'}, 'No recorded actions': {'zh': '没有已记录的措施', 'ru': 'Нет зарегистрированных мер'}, 'Restriction unavailable': {'zh': '限制措施不可用', 'ru': 'Ограничение недоступно'}, 'Describe your appeal': {'zh': '说明申诉理由', 'ru': 'Опишите причину апелляции'}, 'Send a description or a photo with caption.': {'zh': '发送说明或带说明的照片。', 'ru': 'Отправьте описание или фото с подписью.'}, 'Access denied': {'zh': '拒绝访问', 'ru': 'Доступ запрещён'}, 'Requests': {'zh': '请求', 'ru': 'Запросы'}, 'Support delegates': {'zh': '支持授权人员', 'ru': 'Уполномоченные поддержки'}, 'Grant access': {'zh': '授予权限', 'ru': 'Предоставить доступ'}, 'Revoke access': {'zh': '撤销权限', 'ru': 'Отозвать доступ'}, 'Send name, username or user ID': {'zh': '发送姓名、用户名或用户编号', 'ru': 'Отправьте имя, имя пользователя или ID'}, 'Request unavailable': {'zh': '请求不可用', 'ru': 'Запрос недоступен'}, 'Accept and correct': {'zh': '接受并纠正', 'ru': 'Принять и исправить'}, 'Reject and close': {'zh': '拒绝并关闭', 'ru': 'Отклонить и закрыть'}, 'Evidence and history': {'zh': '证据和历史', 'ru': 'Доказательства и история'}, 'Attachments': {'zh': '附件', 'ru': 'Вложения'}, 'Unavailable or access denied': {'zh': '不可用或无权限', 'ru': 'Недоступно или нет доступа'}, 'Unavailable': {'zh': '不可用', 'ru': 'Недоступно'}, 'Restriction changed or evidence unavailable': {'zh': '限制已更改或证据不可用', 'ru': 'Ограничение изменено или доказательства недоступны'}, 'Manual restriction review required': {'zh': '需要人工复核限制', 'ru': 'Требуется ручная проверка ограничения'}, 'Decision recorded': {'zh': '决定已记录', 'ru': 'Решение записано'}, 'Session ended. Open support again.': {'zh': '会话已结束，请重新打开支持。', 'ru': 'Сеанс завершён. Откройте поддержку снова.'}, 'Send text or photo': {'zh': '发送文字或照片', 'ru': 'Отправьте текст или фото'}, 'Choose account to confirm': {'zh': '选择账户以确认', 'ru': 'Выберите аккаунт для подтверждения'}, 'No known account found': {'zh': '未找到已知账户', 'ru': 'Известный аккаунт не найден'}, 'Limit reached or wait one minute': {'zh': '已达上限或请等待一分钟', 'ru': 'Лимит достигнут или подождите минуту'}, 'Appeal already submitted': {'zh': '申诉已提交', 'ru': 'Апелляция уже подана'}, 'Save failed, try again': {'zh': '保存失败，请重试', 'ru': 'Не удалось сохранить, повторите попытку'}, 'Saved': {'zh': '已保存', 'ru': 'Сохранено'}}

def _support_tr(uid, ar, en):
    lang = _support_lang(uid)
    if lang == 'ar': return ar
    if lang == 'en': return en
    return _SUPPORT_TRANSLATIONS.get(en, {}).get(lang, en)

def _support_header(uid=None):
    return '📨 OK | '+{'ar':'مركز الدعم التقني','en':'Technical Support Center','zh':'技术支持中心','ru':'Центр технической поддержки'}.get(_support_lang(uid),'مركز الدعم التقني')

def _support_keyboard(rows):
    rows = list(rows) + [[("❌ إغلاق", "close")]]
    return InlineKeyboardMarkup([[InlineKeyboardButton(label, callback_data='oks:'+action) for label, action in row] for row in rows])

def _support_home(uid):
    tr = lambda a,b: _support_tr(uid,a,b)
    rows = [[(tr('➕ طلب جديد','➕ New request'),'new')],[(tr('📂 طلباتي','📂 My requests'),'mine')], [('🌐 العربية / English / 中文 / Русский','lang')]]
    if _support_allowed(uid): rows.insert(2,[(tr('📨 إدارة طلبات الدعم التقني والاعتراض','Manage contact & appeals'),'staff')])
    if _is_bot_owner(uid): rows.insert(-1,[(tr('🔐 صلاحيات الدعم التقني والاعتراض','🔐 Support access'),'access')])
    return _support_keyboard(rows)

async def _support_screen(update, context, body, keyboard, *, photo=False):
    text = _support_header(update.effective_user.id)+'\n\n'+body
    q = update.callback_query
    if q and protection.console.panels().get(str(update.effective_user.id), {}).get("message_id") != q.message.message_id:
        try:
            await q.edit_message_reply_markup(reply_markup=None)
        except TelegramError:
            pass
    if photo:
        try:
            with open('ok_support.jpg','rb') as f:
                await context.bot.send_photo(update.effective_chat.id, f, caption=text[:1000], reply_markup=keyboard)
            return
        except (OSError, TelegramError): pass
    await context.bot.send_message(update.effective_chat.id,text[:3900],reply_markup=keyboard)

async def _support_open(update, context):
    uid=update.effective_user.id
    context.user_data.pop('ok_support_draft',None)
    await _support_screen(update,context,_support_tr(uid,'كيف نقدر نساعدك؟','How can we help?'),_support_home(uid),photo=True)

async def _support_notify(context, recipients, key, actor):
    for recipient in set(map(int,recipients))-{actor}:
        try:
            await context.bot.send_message(recipient,_support_header(recipient)+'\n'+_support_tr(recipient,'تحديث الطلب: ','Request update: ')+_ticket_number(global_settings['ok_support_tickets'][key]),reply_markup=_support_keyboard([[(_support_tr(recipient,'عرض الطلب','View request'),'view:'+key)]]))
        except TelegramError: logger.warning('support_delivery_failed')

def _support_resolution(t):
    uid=t['uid']
    lang=_support_lang(uid)
    accepted=t.get('resolution')=='accept'
    resolved=t.get('resolution')=='resolve'
    labels={
        'ar': ('تم قبول اعتراضك','تم رفض طلبك','رقم الطلب','المجموعة','تاريخ القرار','سبب الإجراء','حالة الطلب: مغلق','تم تصحيح الإجراء بعد التحقق منه.'),
        'en': ('Appeal accepted','Request rejected','Request number','Group','Decision date','Reason','Request closed','Correction verified.'),
        'zh': ('申诉已接受','请求已拒绝','请求编号','群组','决定日期','原因','请求已关闭','已验证纠正措施。'),
        'ru': ('Апелляция принята','Запрос отклонён','Номер запроса','Группа','Дата решения','Причина','Запрос закрыт','Исправление проверено.')}
    a,b,n,g,d,r,c,v=labels.get(lang,labels['ar'])
    headline = ('✅ '+a) if accepted else ('✅ تم إغلاق طلبك بعد المعالجة' if resolved and lang=='ar' else '✅ Request processed and closed' if resolved else '❌ '+b)
    lines=[_support_header(uid), '', headline, str(t.get('member_name') or ''), f'🔖 {n}: {_ticket_number(t)}']
    if t.get('chat_id'): lines.append(f"👥 {g}: {protection.group_title(t['chat_id'])}")
    lines.append(f"📅 {d}: {protection.saudi_time(t.get('decided_at',0))}")
    if accepted:
        lines.append(v)
        if lang == "ar": lines.append("نعتذر عن الإجراء السابق.")
    elif t.get('reason'): lines.append(f"🚨 {r}: {decision_explanation(t['reason'])}")
    lines.append(c)
    return '\n'.join(lines)

def _is_appeal_ticket(t):
    return t.get('category') in ('اعتراض', 'appeal', 'Appeal') or bool(t.get('incident_id'))

_SUPPORT_FINAL = ('closed','resolved','cancelled')

def _support_reply_label(t):
    return {'اعتراض':'رد مخصص على الاعتراض','اقتراح':'الرد على الاقتراح','استفسار':'الرد على الاستفسار','خلل':'الرد على البلاغ التقني','صلاحيات':'الرد على طلب الصلاحيات'}.get(t.get('category'),'الرد على الطلب')

def _support_closed_text(t):
    decision = {'accept':'قبول الاعتراض','reject':'رفض الاعتراض','resolve':'إنهاء الطلب'}.get(t.get('resolution'),'إغلاق الطلب')
    return (f"🔒 سبق معالجة الطلب رقم {_ticket_number(t)}\n"
            f"👤 منفذ القرار: {t.get('decided_name') or 'غير مسجل'}\n"
            f"🛡️ الصفة: {t.get('decided_role') or 'غير مسجلة'}\n"
            f"⚖️ القرار: {decision}\n🕒 {protection.saudi_time(t.get('decided_at') or 0)}")

async def _support_staff_decision(context,t,key,actor):
    for recipient in set(BOT_OWNER_IDS) | {int(x) for x in global_settings.get('ok_support_staff',[]) if str(x).isdigit()}:
        if recipient == t.get('uid'): continue
        try:
            await context.bot.send_message(recipient,_support_header(recipient)+'\n\n'+_support_closed_text(t),reply_markup=_support_keyboard([[('عرض الطلب','view:'+key)]]))
        except TelegramError:
            logger.warning('support_staff_decision_delivery_failed')

async def _support_callback(update, context):
    q=update.callback_query
    try:
        await q.answer()
    except TelegramError:
        pass
    if update.effective_chat.type != ChatType.PRIVATE: return
    uid=update.effective_user.id
    tr=lambda a,b:_support_tr(uid,a,b)
    action=q.data[4:]; parts=action.split(':'); op=parts[0]; key=parts[1] if len(parts)>1 else ''
    logger.info('support_callback uid=%s op=%s key=%s', uid, op, key[:16])
    if op == 'security' and _is_bot_owner(uid):
        workspace = await protection.console.workspace(q, context.bot, uid)
        if workspace:
            await protection.console.access_page(workspace, context.bot, uid)
        return
    if op == 'close':
        # Unified Close semantics: end the current support/menu view and place a
        # fresh security panel at the bottom of the private chat. This is not a
        # Back action; Back remains one navigation step only.
        context.user_data.pop('ok_support_draft', None)
        context.user_data.pop('ok_support_candidates', None)
        try:
            await q.message.delete()
        except TelegramError:
            try:
                await q.edit_message_reply_markup(reply_markup=None)
            except TelegramError:
                pass
        if await protection.console.allowed(context.bot, uid, 'live'):
            try:
                async with protection.console.user_lock(uid):
                    await protection.console.remove_panel(context.bot, uid, workspace=True)
                    protection.console.resume_delivery(uid)
                    await protection.console.update_panel(context.bot, uid, explicit=True)
            except Exception:
                logger.exception('support_close_security_panel_failed uid=%s', uid)
                try:
                    await context.bot.send_message(uid, '⚠️ OK | تعذر إعادة فتح اللوحة الأمنية الآن. اكتب ox.')
                except Exception:
                    pass
        return
    context.user_data.pop('ok_support_draft',None)
    back=[(tr('↩ رجوع','↩ Back'),'home')]
    async def screen(body,rows): await _support_screen(update,context,body,_support_keyboard(rows+[back]))
    if _release_locked(): return await screen(tr('الخدمة متوقفة مؤقتاً','Temporarily unavailable'),[])
    tickets=global_settings.setdefault('ok_support_tickets',{})
    if op=='home':
        context.user_data.pop('ok_support_candidates',None)
        return await _support_open(update,context)
    if op=='lang': return await screen('اختر اللغة / Choose language / 选择语言 / Выберите язык',[[('العربية','setlang:ar'),('English','setlang:en')],[('中文','setlang:zh'),('Русский','setlang:ru')]])
    if op=='setlang' and key in ('ar','en','zh','ru'):
        langs=global_settings.setdefault('ok_support_languages',{}); old=langs.get(str(uid)); langs[str(uid)]=key
        if not save_state(sync=True):
            if old is None: langs.pop(str(uid),None)
            else: langs[str(uid)]=old
        return await _support_open(update,context)
    cats={'appeal':('اعتراض','Appeal'),'access':('صلاحيات','Access'),'bug':('خلل','Technical issue'),'idea':('اقتراح','Suggestion'),'question':('استفسار','Inquiry')}
    if op=='new': return await screen(tr('اختر نوع الطلب','Choose request type'),[[(tr(*v),'category:'+k)] for k,v in cats.items()])
    if op=='category' and key=='appeal':
        records=_appeal_records(uid)
        rows=[]
        for r in records[:10]:
            live=await _appeal_live(context.bot,r,uid)
            rows.append([(protection.group_title(r['chat_id'])[:35]+' | '+live,'appeal:'+r['incident_id'])])
        return await screen(tr('اختر الإجراء محل الاعتراض','Select restriction') if rows else tr('لا توجد إجراءات مسجلة قابلة للاعتراض','No recorded actions'),rows)
    if op=='appeal':
        r=next((r for r in _appeal_records(uid) if r['incident_id']==key),None)
        if not r: return await screen(tr('الإجراء غير متاح','Restriction unavailable'),[])
        context.user_data['ok_support_draft']={'op':'new','category':'اعتراض','until':time.time()+600,'incident_id':key,'chat_id':r['chat_id'],'restriction_at':r.get('at',0),'reason':r.get('reason','')}
        return await screen(tr('اذكر سبب الاعتراض','Describe your appeal'),[])
    if op=='category' and key in cats:
        context.user_data['ok_support_draft']={'op':'new','category':cats[key][0],'until':time.time()+600}
        return await screen(tr('أرسل وصف الطلب أو صورة مع وصفها.','Send a description or a photo with caption.'),[])
    if op in ('mine','staff'):
        if op=='staff' and not _support_allowed(uid): return await screen(tr('غير مصرح','Access denied'),[])
        items=[(k,v) for k,v in tickets.items() if (op=='staff' or v['uid']==uid)]
        items.sort(key=lambda kv:(kv[1]['status']=='open',kv[1]['time']),reverse=True)
        page=int(key) if key.isdigit() else 0; page=min(page,max(0,(len(items)-1)//8))
        rows=[[(('🟢 ' if v['status']=='open' else '⚪ ')+tr(v['category'],next((x[1] for x in cats.values() if x[0]==v['category']),v['category']))+' | '+_ticket_number(v),'view:'+k)] for k,v in items[page*8:page*8+8]]
        nav=[]
        if page: nav.append(('◀',op+':'+str(page-1)))
        if (page+1)*8<len(items): nav.append(('▶',op+':'+str(page+1)))
        if nav: rows.append(nav)
        return await screen(tr('الطلبات','Requests')+f' ({len(items)})',rows)
    if op in ('access','grant','revoke','confirmgrant','confirmrevoke'):
        if not _is_bot_owner(uid): return await screen(tr('غير مصرح','Access denied'),[])
        if op=='access':
            staff = global_settings.get('ok_support_staff', [])
            names = _support_known_accounts()
            return await screen(tr('المفوضون للدعم التقني','Support delegates')+'\n'+'\n'.join(names.get(str(x), {}).get('name', 'حساب '+str(x)) for x in staff),[[(tr('منح صلاحية','Grant access'),'grant')],[(tr('سحب صلاحية','Revoke access'),'revoke')]])
        if op in ('confirmgrant','confirmrevoke'):
            candidates = context.user_data.get('ok_support_candidates', {})
            if candidates.get('until',0) < time.time() or candidates.get('op') != op[7:] or key not in candidates.get('ids',[]):
                return await screen(tr('انتهت الجلسة، افتح الدعم مجدداً','Session ended. Open support again.'),[])
            context.user_data.pop('ok_support_candidates',None)
            old = list(global_settings.get('ok_support_staff', []))
            staff = set(old)
            (staff.add if op=='confirmgrant' else staff.discard)(key)
            global_settings['ok_support_staff'] = sorted(staff)
            if not save_state(sync=True):
                global_settings['ok_support_staff'] = old
                return await screen(tr('تعذر الحفظ، حاول مجدداً','Save failed, try again'),[])
            return await screen(tr('تم تسجيل القرار','Decision recorded'),[])
        context.user_data.pop('ok_support_candidates',None)
        context.user_data['ok_support_draft']={'op':op,'until':time.time()+600}
        return await screen(tr('أرسل الاسم أو اسم المستخدم أو الرقم التعريفي','Send name, username or user ID'),[])
    if op == 'historycase' and _support_allowed(uid) and len(parts) >= 3:
        ticket = tickets.get(key)
        iid = parts[2]
        if not ticket or not (ticket.get('uid') == uid or _support_allowed(uid)):
            return await screen(tr('الطلب غير متاح','Request unavailable'),[])
        item = await protection.records.incident(context.bot, iid, activate=False) or {}
        if not item or item.get('user_id') != ticket.get('uid'):
            return await screen('المخالفة غير متاحة في السجل الحالي',[])
        sample = (protection.incident_sample(item) if item.get('proof') else None) or {}
        text = (sample.get('text') or sample.get('analysis_text') or 'المحتوى الأصلي غير متاح')[:1400]
        verdict = 'مخالفة مؤكدة' if item.get('decision') == 'violation' and item.get('corrected_decision') != 'safe' else 'سليمة' if item.get('corrected_decision') == 'safe' or item.get('decision') == 'safe' else 'قيد المراجعة'
        body = (f"🚨 تفاصيل المخالفة\n👤 {item.get('sender_name') or ticket.get('member_name') or 'غير متاح'}\n"
                f"👥 {protection.group_title(item.get('chat_id'))}\n📅 {protection.saudi_time(item.get('at') or 0)}\n"
                f"📌 التصنيف: {decision_explanation(item.get('reason') or '')}\n⚖️ الحالة: {verdict}\n\n📝 القرينة المحفوظة:\n{text}")
        await context.bot.send_message(uid, body, reply_markup=_support_keyboard([[('↩ سجل العضو','history:'+key)],[('↩ الاعتراض','view:'+key)]]))
        return
    t=tickets.get(key)
    if not t or not (t['uid']==uid or _support_allowed(uid)): return await screen(tr('الطلب غير متاح','Request unavailable'),[])
    if op=='view':
        if _support_allowed(uid) and t.get('incident_id'):
            details = await _appeal_details(context.bot,t)
            if not _support_allowed(uid): return
        rows=[]
        staff_view = _support_allowed(uid) and uid != t.get('uid')
        unresolved = t.get('status') not in ('closed', 'resolved', 'cancelled')
        # Appeal actions must be visible from the appeal itself, not hidden behind
        # the member-history drill-down.  A reply remains available even after a
        # ticket was closed so staff can answer a member without reopening or
        # changing the recorded decision.
        if staff_view:
            if unresolved and t.get('status') != 'processing' and _is_appeal_ticket(t):
                rows.append([('✅ قبول الاعتراض • إلغاء المخالفة ورفع القيد','accept:'+key)])
                rows.append([('⛔ رفض الاعتراض • تثبيت المخالفة واستمرار الإجراء','reject:'+key)])
            if unresolved and t.get('status') != 'processing':
                rows.append([('✍️ '+_support_reply_label(t),'replydecision:'+key)])
            if unresolved and t.get('status') != 'processing' and not _is_appeal_ticket(t):
                rows.append([('✅ إنهاء الطلب وإغلاقه','resolve:'+key)])
        if staff_view and _is_appeal_ticket(t):
            rows.append([('🚨 المخالفة محل الاعتراض','incident:'+key)])
            # The ticket body already includes the linked incident, its evidence,
            # classification and local record. Keep only the member-wide history
            # as a separate drill-down to avoid three buttons showing the same data.
            rows.append([('📚 سجل مخالفات العضو','history:'+key)])
        if t.get('photo'): rows.append([(tr('المرفقات','Attachments'),'photos:'+key)])
        title=_support_header()+' | طلب رقم '+_ticket_number(t)+'\n📅 '+protection.saudi_time(t['time'])+'\n'+({'open':'🟠 بانتظار القرار','closed':'⚪ مغلق','processing':'قيد التنفيذ','review_required':'يتطلب مراجعة'}.get(t['status'],'غير متاح'))
        if staff_view and t.get('status') in _SUPPORT_FINAL:
            title += '\n'+_support_closed_text(t)
        if _support_allowed(uid) and t.get('incident_id'):
            # A staff member arrived here from the support/appeals list, so Back
            # returns one step to that list. Close is separately provided by
            # _support_keyboard and always reopens the security panel.
            return_row=[('↩ رجوع','staff')]
            await context.bot.send_message(uid,html.escape(title)+'\n\n'+details,parse_mode='HTML',reply_markup=_support_keyboard(rows+[return_row]))
            return
        return await _support_screen(update,context,title+'\n'+t['body'][:1500],_support_keyboard(rows+[[('↩ رجوع','staff' if staff_view else 'mine')]]))
    if op=='incident' and _support_allowed(uid):
        body = await _support_incident_record(context.bot, t)
        await context.bot.send_message(uid, body, reply_markup=_support_keyboard([[('↩ رجوع','view:'+key)]]))
        return
    if op=='history' and _support_allowed(uid):
        state = protection.state() or {}
        history = [v for v in state.get("incidents", {}).values() if v.get("user_id") == t.get("uid")]
        history.sort(key=lambda v: max(v.get("at",0) or 0, v.get("decided_at",0) or 0), reverse=True)
        rows = []
        for item in history[:20]:
            verdict = "مخالفة مؤكدة" if item.get("decision") == "violation" and item.get("corrected_decision") != "safe" else "سليمة" if item.get("corrected_decision") == "safe" or item.get("decision") == "safe" else "قيد المراجعة"
            stamp = protection.saudi_time(item.get("at") or item.get("decided_at") or 0)
            rows.append([(f"🚨 {stamp} · {verdict}", f"historycase:{key}:{item.get('id')}")])
        rows.append([('↩ رجوع','view:'+key)])
        await context.bot.send_message(uid, f"📚 سجل مخالفات العضو | {len(history)} حالة\n👇 كل مخالفة زر مستقل لعرض نوعها وقرائنها.", reply_markup=_support_keyboard(rows))
        return
    if op=='evidence' and _support_allowed(uid):
        details = await _appeal_details(context.bot,t)
        if not _support_allowed(uid): return
        await context.bot.send_message(uid,details,parse_mode='HTML',reply_markup=_support_keyboard([[('↩ رجوع','view:'+key)]]))
        return
    if op in ('accept','reject','resolve'):
        if not await _support_can_decide(context.bot, uid, t, accept=(op=='accept')):
            return await screen(tr('غير متاح أو غير مصرح','Unavailable or access denied'),[])
        if t.get('status') in _SUPPORT_FINAL:
            return await screen(_support_closed_text(t),[[('عرض الطلب','view:'+key)]])
        if t.get('status') == 'processing':
            return await screen(tr('غير متاح أو غير مصرح','Unavailable or access denied'),[])
        if (op in ('accept','reject')) != _is_appeal_ticket(t):
            return await screen('الإجراء لا يطابق نوع الطلب',[])
        if op=='accept':
            t['status']='processing'
            if not save_state(sync=True):
                t['status']='open'
                return await screen('تعذر الحفظ',[])
            try:
                i=await protection.records.incident(context.bot,t['incident_id']) if t.get('incident_id') else None
                if not i or not protection.appeal_authorized(uid,i,t):
                    raise ValueError('appeal_link_unavailable')
                await protection.correct(q,context.bot,uid,i['id'],'safe',appeal_ticket=t)
                if i.get('correction_status')!='restriction_restored':
                    raise ValueError('restriction_not_restored')
            except Exception:
                logger.warning('appeal_correction_requires_review')
                t['status']='review_required'
                save_state(sync=True)
                return await screen('⚠️ تعذر تأكيد رفع القيد. لم يغلق الاعتراض؛ يلزم التحقق من القيد يدوياً.',[[('↩ عرض الاعتراض','view:'+key)]])
        previous = dict(t)
        t.update(status='closed',resolution=op,decided_by=uid,decided_name=update.effective_user.full_name,decided_role=('إدارة النظام' if _is_bot_owner(uid) else 'مشرف الدعم التقني'),decided_at=time.time())
        if not save_state(sync=True):
            t.clear(); t.update(previous)
            return await screen(tr('تعذر الحفظ، حاول مجدداً','Save failed, try again'),[])
        await screen(tr('تم تسجيل القرار','Decision recorded')+'\n'+_support_closed_text(t),[[('عرض الطلب','view:'+key)]])
        _background_task(_support_staff_decision(context,t,key,uid))
        try:
            if op == 'accept':
                rows=[]
                if t.get('chat_id'):
                    try:
                        chat=await context.bot.get_chat(t['chat_id'])
                        username=getattr(chat,'username',None)
                        if username:
                            rows=[[InlineKeyboardButton('↩ العودة إلى المجموعة', url='https://t.me/'+username)]]
                    except TelegramError:
                        rows=[]
                await context.bot.send_message(t['uid'], _support_resolution(t), reply_markup=InlineKeyboardMarkup(rows) if rows else None)
            else:
                evidence = await _support_incident_record(context.bot, t) if op == 'reject' and t.get('incident_id') else ''
                await context.bot.send_message(t['uid'], _support_resolution(t) + ('\n\n' + evidence if evidence else ''))
        except TelegramError: logger.warning('support_delivery_failed')
        return
    if op=='replydecision' and _support_allowed(uid) and uid != t.get('uid'):
        if t.get('status') in _SUPPORT_FINAL:
            return await screen(_support_closed_text(t),[[('عرض الطلب','view:'+key)]])
        if t.get('status') == 'processing':
            return await screen('الطلب قيد التنفيذ',[])
        context.user_data['ok_support_draft']={'op':'decisionreply','key':key,'until':time.time()+600}
        return await _support_screen(update,context,'✍️ '+_support_reply_label(t)+'\nأرسل نص الرد. لن يظهر اسم المسؤول للعضو.',_support_keyboard([[('↩ رجوع','view:'+key)]]))
    if op=='photos':
        for f in ([t.get('photo')]+[r.get('photo') for r in t.get('replies',[])])[-10:]:
            if not (t['uid']==uid or _support_allowed(uid)): return
            if f: await context.bot.send_photo(uid,f)
        return
async def _support_input(update,context):
    d=context.user_data.get('ok_support_draft')
    if not d: return False
    uid=update.effective_user.id; msg=update.effective_message; tr=lambda a,b:_support_tr(uid,a,b)
    if d['until']<time.time() or _release_locked():
        context.user_data.pop('ok_support_draft',None); await msg.reply_text(tr('انتهت الجلسة، افتح الدعم مجدداً','Session ended. Open support again.')); return True
    body=(msg.text or msg.caption or '').strip()[:1500]; photo=msg.photo[-1].file_id if msg.photo else None
    if not body and not photo: await msg.reply_text(tr('أرسل نصاً أو صورة','Send text or photo')); return True
    op=d['op']; tickets=global_settings.setdefault('ok_support_tickets',{}); key=d.get('key',''); old=None
    if op in ('grant','revoke'):
        if not _is_bot_owner(uid): return True
        accounts = _support_known_accounts()
        term = body.strip().casefold().lstrip('@')
        matches = [k for k,v in accounts.items() if term and (term == k or term in v.get('name','').casefold() or term == v.get('username','').casefold())]
        if op=='revoke': matches = [k for k in matches if k in global_settings.get('ok_support_staff',[])]
        if body.isascii() and body.isdigit() and 0 < int(body) < 2**52 and body not in matches:
            try:
                account = await context.bot.get_chat(int(body))
                if account.type == 'private':
                    accounts[body] = {'name':account.full_name or body,'username':account.username or ''}
                    if op=='grant' or body in global_settings.get('ok_support_staff',[]): matches.append(body)
            except TelegramError: pass
        matches = [k for k in matches if not _is_bot_owner(int(k))][:20]
        context.user_data.pop('ok_support_draft',None)
        context.user_data['ok_support_candidates']={'op':op,'ids':matches,'until':time.time()+300}
        rows = [[(accounts[k]['name']+' | '+('@'+accounts[k]['username'] if accounts[k].get('username') else k),'confirm'+op+':'+k)] for k in matches]
        await msg.reply_text(_support_header(uid)+'\n'+tr('اختر الحساب لتأكيد الإجراء','Choose account to confirm') if rows else _support_header(uid)+'\n'+tr('لم يتم العثور على حساب معروف','No known account found'),reply_markup=_support_keyboard(rows+[[(tr('↩ الرئيسية','↩ Home'),'home')]]))
        return True
    elif op=='new':
        if len(tickets)>=2000 or sum(v['uid']==uid and v['status']=='open' for v in tickets.values())>=5 or any(v['uid']==uid and time.time()-v['time']<60 for v in tickets.values()): await msg.reply_text(tr('بلغت الحد أو انتظر دقيقة','Limit reached or wait one minute')); return True
        if d.get('incident_id') and any(v.get('incident_id')==d['incident_id'] and v['uid']==uid for v in tickets.values()): await msg.reply_text(tr('سبق تقديم اعتراض على هذا الإجراء','Appeal already submitted')); return True
        key=secrets.token_hex(5); tickets[key]={'uid':uid,'category':d['category'],'body':body,'photo':photo,'time':time.time(),'status':'open','replies':[]}
        tickets[key].update(member_name=update.effective_user.full_name,member_username=update.effective_user.username)
        _ticket_number(tickets[key])
        tickets[key].update({k:d[k] for k in ('incident_id','chat_id','restriction_at','reason') if k in d})
    elif op=='decisionreply':
        ticket=tickets.get(key)
        if not ticket or not _support_allowed(uid) or uid == ticket.get('uid'):
            context.user_data.pop('ok_support_draft',None)
            await msg.reply_text('الاعتراض غير متاح أو غير مصرح لك بالرد عليه')
            return True
        if ticket.get('status') in _SUPPORT_FINAL or ticket.get('status') == 'processing':
            context.user_data.pop('ok_support_draft',None)
            await msg.reply_text(_support_closed_text(ticket) if ticket.get('status') in _SUPPORT_FINAL else 'الطلب قيد التنفيذ')
            return True
        if not body:
            await msg.reply_text('أرسل نص الرد')
            return True
        ticket.setdefault('replies',[]).append({'body':body,'time':time.time(),'staff_id':uid})
        if not save_state(sync=True):
            ticket['replies'].pop()
            await msg.reply_text('تعذر حفظ الرد، حاول مجدداً')
            return True
        context.user_data.pop('ok_support_draft',None)
        try:
            member_name=ticket.get('member_name') or 'العضو'
            await context.bot.send_message(ticket['uid'], f"📨 OK | تحديث {ticket.get('category','الطلب')} رقم {_ticket_number(ticket)}\n👤 {member_name}\n\n{body}")
        except TelegramError:
            logger.warning('support_custom_reply_delivery_failed')
            await msg.reply_text('⚠️ تم حفظ الرد، لكن تعذر إيصاله للعضو.')
            return True
        await msg.reply_text('✅ تم حفظ وإرسال الرد للعضو دون إظهار اسم المسؤول.',reply_markup=_support_keyboard([[('عرض الطلب','view:'+key)]]))
        return True
    elif op=='reply':
        context.user_data.pop('ok_support_draft',None)
        return True
    else: return False
    if not save_state(sync=True):
        if op=='new': tickets.pop(key,None)
        elif op=='reply': tickets[key]=old
        else: global_settings['ok_support_staff']=old
        await msg.reply_text(tr('تعذر الحفظ، حاول مجدداً','Save failed, try again')); return True
    context.user_data.pop('ok_support_draft',None)
    await msg.reply_text(_support_header(uid)+'\n'+tr('تم الحفظ','Saved')+' '+(_ticket_number(tickets[key]) if key in tickets else ''),reply_markup=_support_home(uid))
    if op in ('new','reply'):
        t=tickets[key]; recipients=[t['uid']] if uid!=t['uid'] else set(BOT_OWNER_IDS)|set(global_settings.get('ok_support_staff',[]))
        await _support_notify(context,recipients,key,uid)
    return True


async def _contact_shortcut(update,context):
    from telegram.ext import ApplicationHandlerStop
    await support_command(update,context)
    raise ApplicationHandlerStop

# ── OK security report calendar (private / scoped / read-only) ───────────
# Kept out of protection's moderation callbacks, so browsing a calendar
# never waits for a protection checkpoint or edits live-case decisions.
_SECURITY_REPORT_DRAFTS = {}
_SECURITY_REPORT_MAX_DAYS = 7  # R13: daily/weekly review reports only.
_SECURITY_REPORT_MAX_PAGES_PER_FILE = 30
_SECURITY_REPORT_TTL = 15 * 60
_SECURITY_REPORT_MODES = {
    "all": "📊 شامل مثل التقرير الليلي",
    "detail": "📋 مفصل بالقرائن المتاحة",
    "violations": "🚨 المخالفات فقط",
}


def _security_report_draft(uid, now=None):
    from datetime import date
    now = time.monotonic() if now is None else now
    # Bounded transient per-user UI state; never put dates in persisted bot data.
    for k, record in tuple(_SECURITY_REPORT_DRAFTS.items()):
        if now - record["updated"] > _SECURITY_REPORT_TTL:
            _SECURITY_REPORT_DRAFTS.pop(k, None)
            lock = _SECURITY_REPORT_LOCKS.get(k)
            if lock is not None and not lock.locked():
                _SECURITY_REPORT_LOCKS.pop(k, None)
    if len(_SECURITY_REPORT_DRAFTS) > 128:
        oldest = min(_SECURITY_REPORT_DRAFTS, key=lambda k: _SECURITY_REPORT_DRAFTS[k]["updated"])
        _SECURITY_REPORT_DRAFTS.pop(oldest, None)
        lock = _SECURITY_REPORT_LOCKS.get(oldest)
        if lock is not None and not lock.locked():
            _SECURITY_REPORT_LOCKS.pop(oldest, None)
    draft = _SECURITY_REPORT_DRAFTS.get(uid)
    if draft is None:
        yesterday = datetime.now(ZoneInfo("Asia/Riyadh")).date() - timedelta(days=1)
        draft = {"start": yesterday, "end": yesterday, "mode": "all", "focus": "start",
                 "month": yesterday.replace(day=1), "updated": now}
        _SECURITY_REPORT_DRAFTS[uid] = draft
    draft["updated"] = now
    return draft


def _security_report_markup(draft, *, calendar=False, supervisor=False):
    import calendar as _calendar
    from datetime import date
    rows = []
    if calendar:
        month = draft["month"]
        prev = (month - timedelta(days=1)).replace(day=1)
        next_month = (month.replace(day=28) + timedelta(days=4)).replace(day=1)
        latest = datetime.now(ZoneInfo("Asia/Riyadh")).date() - timedelta(days=1)
        rows.append([InlineKeyboardButton("◀️", callback_data="protect:rp:month:-1"),
                     InlineKeyboardButton(f"📅 {month.year}/{month.month:02}", callback_data="protect:rp:noop"),
                     InlineKeyboardButton("▶️", callback_data="protect:rp:month:1")])
        rows.append([InlineKeyboardButton(x, callback_data="protect:rp:noop") for x in ("س", "ح", "ن", "ث", "ر", "خ", "ج")])
        for week in _calendar.Calendar(firstweekday=5).monthdatescalendar(month.year, month.month):
            buttons = []
            for day in week:
                usable = day.month == month.month and day <= latest
                selected = day == draft["start"] or day == draft["end"]
                label = ("✅" if selected else "") + str(day.day) if usable else "·"
                buttons.append(InlineKeyboardButton(label, callback_data=f"protect:rp:day:{day:%Y%m%d}" if usable else "protect:rp:noop"))
            rows.append(buttons)
        rows.append([InlineKeyboardButton("↩️ رجوع للاختيارات", callback_data="protect:rp:home")])
    else:
        rows.extend([
            [InlineKeyboardButton(f"📅 من: {draft['start']:%Y-%m-%d}", callback_data="protect:rp:focus:start")],
            [InlineKeyboardButton(f"📅 إلى: {draft['end']:%Y-%m-%d}", callback_data="protect:rp:focus:end")],
        ])
        for mode, label in _SECURITY_REPORT_MODES.items():
            if supervisor and mode != "violations":
                continue
            rows.append([InlineKeyboardButton(("✅ " if mode == draft["mode"] else "")+label,
                                              callback_data="protect:rp:mode:"+mode)])
        rows.append([InlineKeyboardButton("📄 إصدار التقرير", callback_data="protect:rp:send")])
    rows.append([InlineKeyboardButton("🏠 لوحة الحماية", callback_data="protect:home"),
                 InlineKeyboardButton("✅ حسناً", callback_data="protect:close_ui")])
    return InlineKeyboardMarkup(rows)


def _security_report_text(draft, *, calendar=False):
    header = "🛡️ <b>OK | مركز إدارة النشر وحماية المحتوى</b>\n📊 <b>التقرير الأمني</b>"
    if calendar:
        target = "بداية الفترة" if draft["focus"] == "start" else "نهاية الفترة"
        return header + f"\n\n📅 اختر {target} من التقويم (بتوقيت السعودية)."
    days = (draft["end"]-draft["start"]).days + 1
    return (header + f"\n\n📅 الفترة: {draft['start']} — {draft['end']} ({days} يوم)"
            + f"\n🗂️ النوع: {_SECURITY_REPORT_MODES[draft['mode']]}"
            + f"\n\nاختر التاريخ والنوع ثم اضغط «إصدار التقرير». الحد الأعلى { _SECURITY_REPORT_MAX_DAYS } يوماً في الطلب لحماية ذاكرة التشغيل.")


def _security_report_render(data, mode):
    # Operate only on a private copy of a read-only report projection.
    from bot_reports import daily_protection_pdf
    import copy as _copy
    if mode == "all":
        return daily_protection_pdf(data)
    data = _copy.deepcopy(data)
    if mode == "detail":
        data["groups"] = []
        data["staff_execution"] = []
    elif mode == "violations":
        def violation(row):
            decision = str(row.get("decision", ""))
            status = str(row.get("status", ""))
            return ("مخالفة" in decision or "مؤكد" in status or "غير مكتمل" in status)
        data["details"] = [r for r in data.get("details", ()) if violation(r)]
        data["processing_details"] = [r for r in data.get("processing_details", ()) if violation(r)]
        data["groups"] = []
        data["staff_execution"] = []
        data["omitted_summary"] = [r for r in data.get("omitted_summary", ())
                                    if len(r) >= 4 and any(x in str(r[3]) for x in ("مؤكد", "غير مكتمل"))]
    return daily_protection_pdf(data)


def _security_report_pdf_series(protection_engine, state, scope, start, end, mode, issuer_name, issuer_role, supervisor=False):
    """Render <=7 days into temporary PDF parts of at most 30 pages each."""
    import os
    import tempfile
    import pymupdf
    from bot_reports import daily_protection_data, daily_protection_pdf, checked_pdf
    from collections import Counter

    days = (end - start).days + 1
    if mode not in _SECURITY_REPORT_MODES or end < start or not 1 <= days <= _SECURITY_REPORT_MAX_DAYS:
        raise ValueError("invalid_security_report_range")
    latest = datetime.now(ZoneInfo("Asia/Riyadh")).date() - timedelta(days=1)
    if end > latest or start.year < 2020:
        raise ValueError("invalid_security_report_date")

    metrics = Counter()
    rows = []
    day = start
    while day <= end:
        data = daily_protection_data(protection_engine, day, state=state, scope=scope, detailed=False)
        totals = data.get("totals", {})
        metrics.update({key: int(totals.get(key) or 0) for key in (
            "detected", "paired", "deleted", "new_restrictions", "reviewed", "pending", "incomplete")})
        rows.append((str(day), int(totals.get("detected") or 0), int(totals.get("paired") or 0)))
        day += timedelta(days=1)

    cover_lines = [
        f"الفترة: {start} إلى {end} — توقيت السعودية",
        f"نوع التقرير: {_SECURITY_REPORT_MODES[mode]}",
        f"مصدر التقرير: {issuer_name} | {issuer_role}",
        f"المخالفات المرصودة: {metrics['detected']}",
        f"المعالجات المكتملة: {metrics['paired']}",
        f"عمليات الحذف المسجلة: {metrics['deleted']}",
        f"الحسابات المقيدة: {metrics['new_restrictions']}",
        f"المراجعات: {metrics['reviewed']}",
        "سري — للمراجعة التشغيلية فقط وغير مخصص للنشر.",
    ] + [f"{d}: رصد {detected} — معالجة {paired}" for d, detected, paired in rows]
    cover_raw = daily_protection_pdf({
        "date": f"{start} — {end}", "period_cover": cover_lines,
        "issuer_name": issuer_name, "issuer_role": issuer_role,
    })

    paths = []
    current = pymupdf.open()

    def flush_current():
        nonlocal current
        if not current.page_count:
            return
        raw = checked_pdf(current.tobytes(garbage=4, deflate=True))
        if len(raw) > 18 * 1024 * 1024:
            raise ValueError("security_report_too_large")
        handle = tempfile.NamedTemporaryFile(prefix="ok_security_", suffix=".pdf", delete=False)
        try:
            handle.write(raw)
            paths.append(handle.name)
        finally:
            handle.close()
        current.close()
        current = pymupdf.open()

    try:
        if not supervisor:
            with pymupdf.open(stream=cover_raw, filetype="pdf") as cover_doc:
                current.insert_pdf(cover_doc)
        del cover_raw
        day = start
        while day <= end:
            report_data = daily_protection_data(
                protection_engine, day, state=state, scope=scope, detailed=(mode == "detail"))
            report_data["issuer_name"] = issuer_name
            report_data["issuer_role"] = issuer_role
            report_data["supervisor_mode"] = supervisor
            raw = _security_report_render(report_data, mode)
            with pymupdf.open(stream=raw, filetype="pdf") as piece:
                if not piece.page_count or piece.is_repaired:
                    raise ValueError("report_pdf_validation_failed")
                src = 0
                while src < piece.page_count:
                    room = _SECURITY_REPORT_MAX_PAGES_PER_FILE - current.page_count
                    if room <= 0:
                        flush_current()
                        room = _SECURITY_REPORT_MAX_PAGES_PER_FILE
                    take = min(room, piece.page_count - src)
                    current.insert_pdf(piece, from_page=src, to_page=src + take - 1)
                    src += take
                    if current.page_count >= _SECURITY_REPORT_MAX_PAGES_PER_FILE:
                        flush_current()
            del raw, report_data
            day += timedelta(days=1)
        flush_current()
        return paths
    except Exception:
        for path in paths:
            try: os.unlink(path)
            except OSError: pass
        raise
    finally:
        current.close()


async def _security_report_calendar_callback(update, context):
    from telegram.ext import ApplicationHandlerStop
    query = update.callback_query
    uid = query.from_user.id
    route = str(query.data or "")
    try:
        await query.answer()  # Acknowledge before any network lookup / rendering.
    except Exception:
        pass
    try:
        if query.message is None or query.message.chat_id != uid or _release_locked():
            return
        # Report access is the 'details' capability, not the ability to run sanctions.
        scope = await protection.console.allowed(context.bot, uid, "details")
        if not scope:
            await query.message.reply_text("🛡️ OK | ما عندك صلاحية التقرير الأمني لهذه المجموعات.")
            return
        draft = _security_report_draft(uid)
        supervisor = not _is_bot_owner(uid)
        if supervisor:
            draft["mode"] = "violations"
        calendar = False
        parts = route.split(":")
        action = parts[2] if len(parts) > 2 else "home"
        if action == "focus" and len(parts) == 4 and parts[3] in ("start", "end"):
            draft["focus"] = parts[3]
            draft["month"] = draft[parts[3]].replace(day=1)
            calendar = True
        elif action == "month" and len(parts) == 4:
            movement = int(parts[3])
            if movement not in (-1, 1):
                return
            month = draft["month"]
            year, mon = month.year, month.month + movement
            if mon == 0: year, mon = year-1, 12
            if mon == 13: year, mon = year+1, 1
            latest = datetime.now(ZoneInfo("Asia/Riyadh")).date() - timedelta(days=1)
            if year < 2020 or (year, mon) > (latest.year, latest.month):
                return
            draft["month"] = month.replace(year=year, month=mon)
            calendar = True
        elif action == "day" and len(parts) == 4:
            from datetime import datetime as _dt
            chosen = _dt.strptime(parts[3], "%Y%m%d").date()
            today = datetime.now(ZoneInfo("Asia/Riyadh")).date()
            if chosen >= today or chosen.year < 2020:
                return
            focus = draft["focus"]
            draft[focus] = chosen
            if draft["start"] > draft["end"]:
                # Keep range valid and intuitive as each endpoint changes.
                draft["end" if focus == "start" else "start"] = chosen
        elif action == "mode" and len(parts) == 4 and parts[3] in _SECURITY_REPORT_MODES:
            draft["mode"] = "violations" if supervisor else parts[3]
        elif action == "send":
            days = (draft["end"] - draft["start"]).days + 1
            workspace = await protection.console.workspace(query, context.bot, uid)
            if not workspace:
                await query.message.reply_text("⚠️ OK | تعذر فتح مساحة التقرير.")
                return
            target = workspace
            if not 1 <= days <= _SECURITY_REPORT_MAX_DAYS:
                await _panel_replace(target, f"🛡️ OK | اختر فترة من 1 إلى {_SECURITY_REPORT_MAX_DAYS} يوماً.",
                                     reply_markup=_security_report_markup(draft, calendar=False, supervisor=supervisor))
                return
            if _SECURITY_REPORT_JOBS:
                await query.message.reply_text("⏳ OK | يوجد تقرير قيد الإعداد. حاول بعد اكتماله.")
                return
            start, end, mode = draft["start"], draft["end"], draft["mode"]
            issuer = protection.actor_name(uid)
            from bot_reports import _pdf_role
            role = _pdf_role(uid)
            _SECURITY_REPORT_JOBS.add(uid)
            async def build_report():
                progress = None
                try:
                    progress = await context.bot.send_message(chat_id=uid, text="📊 OK | جاري إعداد التقرير… 10%")
                    async def stage(text):
                        try:
                            await asyncio.wait_for(progress.edit_text(text), timeout=8)
                        except Exception:
                            logger.warning("security_report_progress_failed uid=%s", uid)
                    allowed = await protection.console.allowed(context.bot, uid, "details")
                    if not allowed:
                        raise PermissionError("report_scope_revoked")
                    await stage("📊 OK | جاري إعداد التقرير… 25%\nتهيئة السجلات والقرائن")
                    # Telegram persistence and report archive reads share the same
                    # connection pool. Never compete with an active checkpoint.
                    waited = 0
                    while _BACKUP_LOCK.locked() and waited < 90:
                        await stage(f"📊 OK | جاري إعداد التقرير… 25%\nانتظار اكتمال حفظ آمن ({waited}s)")
                        await asyncio.sleep(2)
                        waited += 2
                    await stage("📊 OK | جاري إعداد التقرير… 35%\nجمع السجلات والقرائن")
                    try:
                        state = await asyncio.wait_for(
                            protection.records.report_state(context.bot, allowed, incidents_only=True), timeout=60
                        )
                    except (asyncio.TimeoutError, TimedOut):
                        await stage("📊 OK | إعادة محاولة قراءة الأرشيف… 40%")
                        await asyncio.sleep(2)
                        state = await asyncio.wait_for(
                            protection.records.report_state(context.bot, allowed, incidents_only=True), timeout=60
                        )
                    central = await protection.console.central_scope(context.bot, uid)
                    from group_protection import incident_pending
                    state = {**state, "incidents": {iid: item for iid, item in state.get("incidents", {}).items()
                             if item.get("chat_id") in allowed and (item.get("chat_id") in central or not incident_pending(item))}}
                    await stage("📊 OK | جاري إعداد التقرير… 55%\nتقسيمه إلى ملفات آمنة — 30 صفحة لكل ملف")
                    async with _SECURITY_REPORT_RENDER_LIMIT:
                        paths = await asyncio.to_thread(
                            _security_report_pdf_series, protection, state, allowed, start, end, mode, issuer, role, supervisor)
                    if not allowed <= await protection.console.allowed(context.bot, uid, "details"):
                        import os
                        for path in paths:
                            try: os.unlink(path)
                            except OSError: pass
                        raise PermissionError("report_scope_revoked")
                    import os
                    total_parts = len(paths)
                    try:
                        for part_no, path in enumerate(paths, 1):
                            pct = 70 + int(25 * part_no / max(total_parts, 1))
                            await stage(f"📊 OK | جاري إرسال التقرير… {pct}%\nالجزء {part_no} من {total_parts}")
                            filename = f"OK_security_{mode}_{start:%Y%m%d}_{end:%Y%m%d}_report_{part_no}.pdf"
                            with open(path, "rb") as stream:
                                await context.bot.send_document(
                                    chat_id=uid, document=stream, filename=filename,
                                    read_timeout=60, write_timeout=90, connect_timeout=15, pool_timeout=15,
                                    caption=(f"🛡️ OK | تقرير أمني سري — رقم {part_no} من {total_parts}\n"
                                             f"📅 {start} — {end}\nالمصدر: {issuer} | {role}\nسري وليس للنشر."))
                            try: os.unlink(path)
                            except OSError: pass
                    finally:
                        for path in paths:
                            try: os.unlink(path)
                            except OSError: pass
                    del paths, state
                    try:
                        import gc
                        gc.collect()
                    except Exception:
                        pass
                    await stage(f"✅ OK | اكتمل إعداد وإرسال التقرير ({total_parts} ملف) — 100%")
                except Exception:
                    logger.exception("security_report_background_failed uid=%s", uid)
                    if progress:
                        try:
                            await progress.edit_text("⚠️ OK | تعذر إعداد التقرير. تم تسجيل الخطأ.")
                        except Exception:
                            pass
                finally:
                    _SECURITY_REPORT_JOBS.discard(uid)
            _background_task(build_report(), service=True)
            return
        elif action not in ("home", "noop") and route not in ("protect:live:report", "protect:export"):
            return
        if action == "noop":
            return
        workspace = await protection.console.workspace(query, context.bot, uid)
        if not workspace:
            await query.message.reply_text("⚠️ OK | تعذر فتح لوحة التقارير الآن.")
            return
        await _panel_replace(workspace, _security_report_text(draft, calendar=calendar),
                             reply_markup=_security_report_markup(draft, calendar=calendar, supervisor=supervisor), parse_mode="HTML")
    except Exception as exc:
        logger.exception("security_report_calendar_failed type=%s", type(exc).__name__)
        try:
            message = ("🛡️ OK | التقرير أكبر من الحد الآمن للذاكرة. اختر فترة أقصر أو تقرير المخالفات فقط."
                       if str(exc) in ("security_report_too_many_pages", "security_report_too_large")
                       else "🛡️ OK | تعذر إعداد التقرير حالياً. تم تسجيل الخطأ، ولم يُصدر ملف غير مكتمل.")
            await query.message.reply_text(message)
        except Exception:
            pass
    finally:
        # Report routes are excluded from the legacy handler at registration.
        pass


_SECURITY_REPORT_JOBS = set()
_SECURITY_REPORT_RENDER_LIMIT = asyncio.Semaphore(1)  # Bound parallel PDF generation under Render memory quota.

def register_handlers():
    global _HANDLERS_REGISTERED
    if _HANDLERS_REGISTERED:
        return
    application.add_handler(MessageHandler(filters.TEXT & filters.Regex(r"(?i)^\s*sc\s*$") & (filters.ChatType.PRIVATE | filters.ChatType.GROUPS), _contact_shortcut), group=-6)
    # ========= أوامر أساسية =========
    application.add_handler(CallbackQueryHandler(_support_callback, pattern=r"^oks:", block=False), group=0)
    application.add_handler(CommandHandler("start", start_with_token))
    application.add_handler(CommandHandler("ok", cmd_temp_ok))
    application.add_handler(CommandHandler("register", cmd_register))
    application.add_handler(CommandHandler("mychats", cmd_mychats))
    application.add_handler(CommandHandler("ping", cmd_ping))
    application.add_handler(CommandHandler("protection", protection.menu))
    application.add_handler(CommandHandler("ck", protection.diagnose_group))
    application.add_handler(CommandHandler(["support", "support_list", "support_view", "support_reply", "support_close", "support_reopen", "support_grant", "support_revoke"], support_command))
    application.add_handler(MessageHandler(
        filters.ChatType.PRIVATE & filters.TEXT & filters.Regex(r"(?i)^\s*/?ox\s*$"),
        protection.console.ox, block=False), group=-7)
    application.add_handler(CommandHandler("reports", reports.menu))
    application.add_handler(CallbackQueryHandler(
        _security_report_calendar_callback,
        pattern=r"^(?:protect:live:report|protect:export(?:$|:)|protect:rp:)", block=False), group=-1)
    application.add_handler(CommandHandler("x", protection.spam_command))
    application.add_handler(CommandHandler("spam", protection.spam_command))
    application.add_handler(
        CallbackQueryHandler(reports.callback, pattern=r"^report:", block=True),
        group=0,
    )
    application.add_handler(
        CallbackQueryHandler(protection.callback, pattern=r"^protect:(?!(?:live:report$|export(?:$|:)|rp:))", block=False),
        group=0,
    )
    application.add_handler(
        MessageHandler(filters.ChatType.GROUPS & ~filters.COMMAND, protection.intake),
        group=2,
    )
    application.add_handler(
        ChatMemberHandler(protection.member_update, ChatMemberHandler.CHAT_MEMBER),
        group=2,
    )
    application.add_handler(
        MessageHandler(
            filters.ChatType.GROUPS & filters.StatusUpdate.ALL,
            protection.service_intake,
        ),
        group=3,
    )

    # ========= تحديثات العضوية =========
    application.add_handler(
        ChatMemberHandler(handle_chat_member_update, ChatMemberHandler.CHAT_MEMBER)
    )
    application.add_handler(
        ChatMemberHandler(handle_my_member_update, ChatMemberHandler.MY_CHAT_MEMBER)
    )

    # ========= تسجيل أي رسالة في المجموعات/القنوات =========
    application.add_handler(
        MessageHandler(
            (filters.ChatType.GROUPS | filters.ChatType.CHANNEL) & ~filters.COMMAND,
            auto_register_chat,
        ),
        group=0,
    )

    # ========= أزرار Callback =========
    application.add_handler(
        CallbackQueryHandler(
            handle_reactions, pattern=r"^(like|dislike|option[2-5]):", block=True
        ),
        group=0,
    )
    application.add_handler(
        CallbackQueryHandler(
            handle_campaign_buttons,
            pattern=r"^(show_stats|stop_rebroadcast):",
            block=True,
        ),
        group=0,
    )
    application.add_handler(
        CallbackQueryHandler(
            handle_control_buttons, pattern=r"^(panel:|perm:)", block=True
        ),
        group=1,
    )
    application.add_handler(
        CallbackQueryHandler(
            on_button,
            pattern=r"^(?!(?:like:|dislike:|option[2-5]:|protect:|report:|panel:|perm:|show_stats:|stop_rebroadcast:)).+",
            block=True,
        ),
        group=0,
    )

    # ========= PRIVATE shortcuts =========
    # ok2030x: افتح لوحة التحكم مباشرة (أولوية أعلى من أي شيء في الخاص)
    application.add_handler(
        MessageHandler(
            filters.ChatType.PRIVATE & filters.TEXT & filters.Regex(OK_ADMIN_SECRET_REGEX),
            cmd_panel,
            block=True,
        ),
        group=-5,
    )
    # ok: ابدأ جلسة النشر
    application.add_handler(
        MessageHandler(
            filters.ChatType.PRIVATE & filters.TEXT & filters.Regex(OK_ONLY_REGEX),
            start_publishing_keyword,
            block=True,
        ),
        group=-4,
    )

    # باقي رسائل الخاص (جامع)
    application.add_handler(
        MessageHandler(
            filters.ChatType.PRIVATE
            & ~filters.COMMAND
            & ~(
                filters.TEXT
                & (filters.Regex(OK_ADMIN_SECRET_REGEX) | filters.Regex(OK_ONLY_REGEX)
                   | filters.Regex(r"(?i)^\s*/?ox\s*$"))
            ),
            handle_admin_input,
        ),
        group=0,
    )

    # ========= Error handler =========
    application.add_error_handler(error_handler)
    _HANDLERS_REGISTERED = True


# =============================
# Lifecycle
# =============================
async def _ensure_webhook(*, force: bool = False) -> bool:
    global _LAST_SET_TS, _WEBHOOK_HEADER_BOUND
    try:
        async with _WEBHOOK_LOCK:
            now = time.time()
            # امنع الإلحاح إذا ضُبط حديثًا
            if not force and (now - _LAST_SET_TS) < 25:
                return True

            # ابنِ عنوان الويبهوك من دالتك إن وجدت، وإلا من BASE_URL
            build_fn = globals().get("build_webhook_url")
            if callable(build_fn):
                desired_url = build_fn()
            else:
                base = (globals().get("BASE_URL") or "").rstrip("/")
                desired_url = f"{base}/webhook/{WEBHOOK_SECRET}" if base else None

            if not desired_url:
                logger.warning("BASE_URL/PUBLIC_URL غير متاح… تخطّي ضبط الويبهوك الآن.")
                return False

            bot = application.bot

            # افحص الحالة الحالية
            try:
                info = await bot.get_webhook_info()
                current_url = getattr(info, "url", None)
            except Exception:
                current_url = None

            need_set = (
                force or (current_url != desired_url) or not _WEBHOOK_HEADER_BOUND
            )

            if need_set:
                try:
                    await bot.set_webhook(
                        url=desired_url,
                        secret_token=WEBHOOK_HEADER_SECRET,
                        drop_pending_updates=False,
                        allowed_updates=[
                            "message",
                            "edited_message",
                            "callback_query",
                            "chat_member",
                            "my_chat_member",
                            "channel_post",
                            "edited_channel_post",
                        ],
                        max_connections=40,
                    )
                except RetryAfter as e:
                    # معالجة Rate Limit
                    await asyncio.sleep(getattr(e, "retry_after", 1) + 0.5)
                    await bot.set_webhook(
                        url=desired_url,
                        secret_token=WEBHOOK_HEADER_SECRET,
                        drop_pending_updates=False,
                        allowed_updates=[
                            "message",
                            "edited_message",
                            "callback_query",
                            "chat_member",
                            "my_chat_member",
                            "channel_post",
                            "edited_channel_post",
                        ],
                        max_connections=40,
                    )

                _WEBHOOK_HEADER_BOUND = True
                logger.info("Webhook configured with authenticated delivery")
            else:
                logger.info("Webhook URL and delivery authentication are configured")

            _LAST_SET_TS = now
            return True
    except Exception:
        logger.exception("_ensure_webhook failed")
        return False


async def _retry_webhook_soon():
    """محاولة مؤجلة لضبط الويبهوك إذا كان عنوان الخدمة يتأخر بالظهور على Render."""
    try:
        await asyncio.sleep(8)
        await _ensure_webhook(force=True)
    except Exception:
        logger.exception("_retry_webhook_soon failed")


# ======= استبدل حدث الإقلاع الحالي بهذا الإصدار المحسّن =======
async def _notify_persistent_state_gate(bot, reason):
    """Best-effort private alert; never include backup contents or credentials."""
    safe_reason = reason if reason in ("restore_conflict", "restore_unavailable", "knowledge_invalid", "knowledge_checkpoint_failed") else "state_unverified"
    text = (
        "\u26a0\ufe0f \u062a\u0648\u0642\u0641 \u0627\u0644\u0628\u0648\u062a \u0644\u062d\u0645\u0627\u064a\u0629 \u0627\u0644\u0628\u064a\u0627\u0646\u0627\u062a.\n"
        "\u062a\u0639\u0630\u0631 \u0627\u0644\u062a\u062d\u0642\u0642 \u0645\u0646 \u0627\u0644\u0646\u0633\u062e\u0629 \u0627\u0644\u0645\u062d\u0641\u0648\u0638\u0629 \u0623\u0648 \u062a\u0648\u0627\u0641\u0642 \u0627\u0644\u0645\u0639\u0631\u0641\u0629.\n"
        f"\u0631\u0645\u0632 \u0627\u0644\u062d\u0627\u0644\u0629: {safe_reason}. \u062a\u0645 \u0645\u0646\u0639 \u0628\u062f\u0621 \u0627\u0644\u062a\u0646\u0641\u064a\u0630 \u0627\u0644\u0639\u0642\u0627\u0628\u064a \u062a\u0644\u0642\u0627\u0626\u064a\u064b\u0627."
    )
    for owner_id in BOT_OWNER_IDS:
        try:
            await bot.send_message(chat_id=owner_id, text=text)
        except Exception:
            logger.warning("persistent_state_owner_notice_failed owner_id=%s", owner_id)


@app.on_event("startup")
async def _startup():
    global _STARTED, _STATE_WRITES_ALLOWED
    if _STARTED:
        return
    if TELEGRAM_REMOTE_PERSISTENCE and (
        not TG_BACKUP_CHAT_ID
        or os.getenv("RESTORE_FROM_TG_ON_BOOT", "1").lower() in ("0", "false")
        or os.getenv("ALLOW_EMPTY_STATE_BOOT", "0") == "1"
    ):
        raise RuntimeError(
            "Diskless mode requires the existing Telegram backup group and nonempty boot restoration"
        )
    if application.job_queue is None:
        raise RuntimeError(
            "python-telegram-bot[job-queue] is required for scheduled republication"
        )
    protection.armed.clear()
    protection.generation += 1
    media_status = media_analysis.runtime_tools_status()
    logger.info("free_moderation status=%s endpoint=moderations-only", protection.free_ai.status_label())
    logger.info("free_visual_moderation status=%s endpoint=moderations-only", protection.free_ai.image_status_label())
    logger.info(
        "أدوات تحليل الوسائط | OCR=%s اللغات=%s FFmpeg=%s",
        "متاح" if media_status["ocr_available"] else "غير متاح",
        ",".join(media_status["ocr_languages"]) or "لا توجد",
        "متاح" if media_status["ffmpeg_available"] else "غير متاح",
    )
    register_handlers()
    await application.initialize()
    try:
        loaded = load_state()
        restored = False
        if os.getenv("RESTORE_FROM_TG_ON_BOOT", "1").lower() not in ("0", "false"):
            restored = await restore_state_from_tg(application.bot)
        if _LAST_RESTORE_RESULT.get("status") == "conflict" or _LAST_RESTORE_RESULT.get(
            "review_required"
        ):
            await _notify_persistent_state_gate(application.bot, "restore_conflict")
            raise RuntimeError(
                "Backup recovery conflict; no campaign state was replaced"
            )
        if not loaded and not restored:
            reason = globals().get("_NEED_TG_RESTORE", "invalid")
            if reason == "missing" and os.getenv("ALLOW_EMPTY_STATE_BOOT", "0") == "1":
                _STATE_WRITES_ALLOWED = True
                logger.warning("Explicit new-install empty state enabled")
            else:
                await _notify_persistent_state_gate(
                    application.bot,
                    "restore_unavailable"
                    if _LAST_RESTORE_RESULT.get("status") in ("unavailable", "no_backup")
                    else "restore_conflict",
                )
                raise RuntimeError(
                    "Persistent state unavailable; refusing empty campaign state"
                )
        if TELEGRAM_REMOTE_PERSISTENCE and not restored:
            await _notify_persistent_state_gate(application.bot, "restore_unavailable")
            raise RuntimeError(
                "Diskless startup requires a verified Telegram backup reference"
            )
        globals().pop("_NEED_TG_RESTORE", None)
        try:
            knowledge_migrated = protection.prepare_permanent_knowledge()
            for ref in protection.records.metadata():
                if await asyncio.wait_for(protection.records.load(application.bot, ref), timeout=20) is None:
                    raise ValueError("Security record archive unavailable")
            for ref in protection.knowledge().get("auto_archive_pages", []):
                if await protection.load_auto_archive_page(application.bot, ref) is None:
                    raise ValueError("Knowledge archive unavailable")
        except Exception:
            await _notify_persistent_state_gate(application.bot, "knowledge_invalid")
            raise RuntimeError(
                "Persistent security knowledge is invalid or newer than this code"
            ) from None
        if knowledge_migrated:
            if not save_state(sync=True) or not await protection.persist(application.bot):
                await _notify_persistent_state_gate(
                    application.bot, "knowledge_checkpoint_failed"
                )
                raise RuntimeError(
                    "Security knowledge migration was not externally confirmed"
                )
        restriction_reconciliation = await protection.reconcile_restrictions(
            application.bot
        )
        logger.info(
            "restriction_reconcile checked=%s changed=%s unavailable=%s",
            restriction_reconciliation["checked"],
            restriction_reconciliation["changed"],
            restriction_reconciliation["unavailable"],
        )
        _security_record_reconciliation()
        # Restore jobs before starting the scheduler and accepting updates.
        if not await _archive_approved_legacy_rebroadcast(application.bot):
            raise RuntimeError(
                "Exact legacy archive target or remote checkpoint requires review"
            )
        _restore_rebroadcasts(application)
        _install_backup_check(application)
        await application.start()
        if application.job_queue:
            if not application.job_queue.get_jobs_by_name("ok_runtime_heartbeat"):
                application.job_queue.run_repeating(
                    _log_operational_heartbeat, interval=60, first=15,
                    name="ok_runtime_heartbeat", job_kwargs={"misfire_grace_time": 15, "coalesce": True},
                )
            if not application.job_queue.get_jobs_by_name("resource_usage_summary"):
                application.job_queue.run_repeating(
                    _log_resource_usage, interval=300, first=60,
                    name="resource_usage_summary",
                    job_kwargs={"misfire_grace_time": 15, "coalesce": True, "max_instances": 1},
                )
        protection.restore_pending_notices()
        # Reconcile live permissions continuously; startup is not the only
        # opportunity to recover an ENFORCE group after a Telegram timeout.
        if application.job_queue and not application.job_queue.get_jobs_by_name("ok_protection_rearm"):
            async def _protection_rearm_tick(context):
                try:
                    await protection.restore_configured_protection(context.bot)

                except Exception as exc:
                    logger.warning("protection_rearm_tick_failed type=%s", type(exc).__name__)
            application.job_queue.run_repeating(
                _protection_rearm_tick, interval=90, first=30,
                name="ok_protection_rearm",
                job_kwargs={"misfire_grace_time": 15, "coalesce": True, "max_instances": 1},
            )
        _STARTED = True
        async def _initial_protection_restore():
            await protection.restore_configured_protection(application.bot)

        _background_task(_initial_protection_restore(), service=True)
        if application.job_queue:
            try:
                daily_reports.install(application)
            except Exception as exc:
                logger.warning("daily_protection_schedule_failed type=%s", type(exc).__name__)
            # ProtectionConsole has no scheduler installer in this runtime.
            # Do not let an optional console hook raise AttributeError or mask
            # successful installation of the daily protection report jobs.
            console_install = getattr(protection.console, "install", None)
            if callable(console_install):
                try:
                    console_install(application)
                except Exception as exc:
                    logger.warning("security_console_schedule_failed type=%s", type(exc).__name__)
        _background_task(_auto_setup_and_warmup(), service=True)
        _background_task(_webhook_watchdog(), service=True)
        _background_task(autosave_loop(), service=True)
        _background_task(_freeze_watchdog(), service=True)
        _background_task(_resync_all_keyboards(application.bot), service=True)
    except Exception:
        _STATE_WRITES_ALLOWED = False
        if getattr(application, "running", False):
            await application.stop()
        await application.shutdown()
        raise


def _security_record_reconciliation():
    """Read-only accounting audit using the canonical hot/cold index."""
    totals = [0, 0, 0]
    gaps = []
    for iid, cid, stamp, mid, detected, processed, pending in protection.records.summaries():
        for index, value in enumerate((detected, processed, pending)):
            totals[index] += value
        if detected != processed + pending:
            gaps.append(iid)
    if gaps:
        logger.error("security_record_reconcile gaps=%s ids=%s", len(gaps), gaps[:20])
    else:
        logger.info("security_record_reconcile detected=%s processed=%s pending=%s gaps=0", *totals)
    return totals, gaps


async def _freeze_watchdog():
    logger.info("ok_freeze_hotfix active=1 intake_timeout_s=4")
    loop = asyncio.get_running_loop()
    while True:
        expected = loop.time() + 1.0
        await asyncio.sleep(1.0)
        lag = loop.time() - expected
        if lag >= 1.0:
            logger.warning("ok_event_loop_lag duration_ms=%.0f webhook_queue=%s", lag * 1000, application.update_queue.qsize())


async def _log_operational_heartbeat(context=None):
    """Lightweight periodic proof that the event loop and webhook service are alive."""
    try:
        logger.info("ok_runtime_heartbeat state=%s service=%s", "ready" if _STARTED else "starting", "webhook")
        if _STARTED:
            _security_record_reconciliation()
            retry_job = getattr(protection, "_historical_retry_job", None)
            if retry_job is None or retry_job.done():
                protection._historical_retry_job = _background_task(protection.retry_historical_checkpoints(application.bot), service=True)
            # At most one archived page per heartbeat; never block the webhook
            # or turn an unverified historical summary into a claimed action.
            job = getattr(protection.records,"_departure_reconcile_job",None)
            if job is None or job.done():
                protection.records._departure_reconcile_job = _background_task(protection.records.reconcile_one_departed_page(application.bot),service=True)
            logger.info("protection_queue_health webhook=%s text=%s media=%s ai=%s historical=%s text_worker=%s media_worker=%s",
                        application.update_queue.qsize(), protection.queue.qsize(),
                        protection.media_queue.qsize(), protection.free_ai_queue.qsize(),
                        len(protection.forward_decision_jobs),
                        bool(protection.worker and not protection.worker.done()),
                        bool(protection.media_worker and not protection.media_worker.done()))
            # Recover explicitly retryable deliveries without replaying accepted
            # or ambiguous sends. Existing per-group worker locks prevent overlap.
            for event in (protection.state() or {}).get("events", []):
                if not event.get("notice_closed") and "retryable" in event.get("notice_attempts", {}).values():
                    protection.arm_notice(event["chat_id"])
    except Exception:
        logger.exception("ok_runtime_heartbeat_failed")


async def _log_resource_usage(context=None):
    """Periodic compact runtime sample; optional dependency fails open."""
    try:
        import psutil

        process = psutil.Process(os.getpid())
        rss_mb = process.memory_info().rss / (1024 * 1024)
        cpu_pct = process.cpu_percent(interval=None)
        logger.info("موارد التشغيل | ذاكرة=%.1fMB | معالج=%.1f%%", rss_mb, cpu_pct)
        if rss_mb >= 450:
            # Trim process-local presentation caches only. Durable protection
            # knowledge/state is never discarded by memory pressure handling.
            import gc
            before = rss_mb
            try:
                protection.console.image_cache.clear()
                protection.console.role_cache.clear()
                protection.console.panel_checks.clear()
                protection.console.panel_diagnostics.clear()
            except Exception:
                pass
            collected = gc.collect()
            # On Linux/glibc, return free allocator arenas to the OS when possible.
            # This touches only released process memory; durable protection state is untouched.
            try:
                import ctypes
                libc = ctypes.CDLL("libc.so.6")
                trim = getattr(libc, "malloc_trim", None)
                if trim is not None:
                    trim(0)
            except Exception:
                pass
            after = process.memory_info().rss / (1024 * 1024)
            logger.warning("memory_high_water before=%.1fMB after_gc=%.1fMB collected=%s incidents=%s tickets=%s panels=%s",
                           before, after, collected,
                           len((protection.state() or {}).get('incidents',{})),
                           len(global_settings.get('ok_support_tickets',{})),
                           len(global_settings.get('security_live_panels',{})))
    except Exception as exc:
        logger.warning("تعذر قياس موارد التشغيل | السبب=%s", type(exc).__name__)


@app.on_event("shutdown")
async def _shutdown():
    global _STARTED, _BACKUP_CHECK_JOB
    _STARTED = False
    if getattr(application, "running", False):
        await application.stop()
    publishing = [task for task in _BACKGROUND_TASKS if task not in _SERVICE_TASKS]
    if publishing:
        await asyncio.gather(*publishing, return_exceptions=True)
    services = list(_SERVICE_TASKS)
    for task in services:
        task.cancel()
    if services:
        await asyncio.gather(*services, return_exceptions=True)
    save_state(sync=True)
    if TELEGRAM_REMOTE_PERSISTENCE:
        await _confirm_remote_state(application.bot)
    _REBROADCAST_JOBS.clear()
    _BACKUP_CHECK_JOB = None
    await application.shutdown()

# OK WEB-01: Telegram-authenticated read-only dashboard.
from fastapi.responses import HTMLResponse as _OKWebHTML, JSONResponse as _OKWebJSON, RedirectResponse as _OKWebRedirect
from pathlib import Path as _OKWebPath
_OK_WEB_HEADERS = {'Cache-Control':'no-store','X-Content-Type-Options':'nosniff','X-Frame-Options':'DENY','Referrer-Policy':'no-referrer'}
_WEB_ORIGIN = 'https://puok2030.onrender.com'
_WEB_SESSION_TTL = 30 * 86400
_WEB_AVATARS = {}

def _web_session_key():
    import hmac
    secret = os.getenv('TELEGRAM_OIDC_CLIENT_SECRET', '').strip()
    if not secret:
        raise HTTPException(status_code=503)
    return hmac.digest(secret.encode(), b'OK-web-session-v1', 'sha256')

def _web_session(request):
    import jwt
    try:
        entry = jwt.decode(request.cookies.get('ok_web_session',''), _web_session_key(), algorithms=['HS256'], audience='ok-web', issuer=_WEB_ORIGIN, options={'require':['exp','iat','jti','uid']})
        uid = int(entry['uid'])
        if entry['jti'] in global_settings.get('ok_web_revoked_sessions', {}) or not _is_security_panel_owner(uid):
            raise ValueError('revoked')
        return entry
    except Exception:
        raise HTTPException(status_code=401)

def _web_uid(request):
    return int(_web_session(request)['uid'])

def _web_revoke(request):
    try:
        entry = _web_session(request)
    except HTTPException:
        return
    now = time.time()
    revoked = {k:v for k,v in global_settings.get('ok_web_revoked_sessions', {}).items() if v > now}
    revoked[entry['jti']] = entry['exp']
    global_settings['ok_web_revoked_sessions'] = revoked
    save_state(sync=True)

# Official Telegram OIDC: authorization code + PKCE, browser-bound state.
import base64 as _oidc_b64
from urllib.parse import urlencode as _oidc_query
import httpx as _oidc_http

_OIDC_PENDING = {}
_OIDC_ISSUER = "https://oauth.telegram.org"
_OIDC_CALLBACK = _WEB_ORIGIN + "/ok-web/oidc/callback"

def _oidc_config():
    return os.getenv("TELEGRAM_OIDC_CLIENT_ID", "").strip(), os.getenv("TELEGRAM_OIDC_CLIENT_SECRET", "").strip()

from fastapi.responses import FileResponse as _OKAssetResponse

@app.get('/ok-web/assets/{name}', include_in_schema=False)
async def ok_web_brand_asset(name: str):
    types = {'OK_WELCOME_2026.webp': 'image/webp', 'nook.jpg': 'image/jpeg'}
    if name not in types:
        raise HTTPException(status_code=404)
    path = _OKWebPath(__file__).with_name(name)
    if not path.is_file():
        raise HTTPException(status_code=404)
    return _OKAssetResponse(path, media_type=types[name], headers={'Cache-Control':'public, max-age=3600','X-Content-Type-Options':'nosniff'})

_OK_LOGIN_TEMPLATE = '<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>OK | تسجيل الدخول الآمن</title><link rel="icon" href="/ok-web/assets/nook.jpg"><style>*{box-sizing:border-box}body{margin:0;min-height:100svh;color:#edf8ff;font-family:Tahoma,Arial,sans-serif;background:radial-gradient(ellipse at 80% 15%,#123c67,transparent 55%),#061020}main{max-width:1500px;margin:auto;padding:32px;min-height:100svh;display:grid;align-content:center;gap:28px}.top{display:flex;align-items:center;justify-content:space-between;color:#9bcbe5;font-size:14px;letter-spacing:1px}.top b{font-size:24px;color:white}.layout{display:grid;grid-template-columns:minmax(280px, .85fr) minmax(0,1.65fr);gap:40px;align-items:center}.visual{position:relative;padding:3px;border-radius:25px;background:linear-gradient(135deg,#48dfff,#173c75,#f4bc52);box-shadow:0 0 65px #008cff40;animation:glow 5s infinite}.banner{display:block;width:100%;height:auto;border-radius:22px}.eyebrow{color:#66dcff;font-size:14px;letter-spacing:2px}h1{font-size:clamp(30px,3.4vw,54px);line-height:1.35;margin:18px 0}p{color:#b8d1e7;line-height:1.9;font-size:18px}.features{display:grid;gap:10px;margin:25px 0}.feature{display:flex;align-items:center;gap:12px;padding:12px 16px;border:1px solid #234b68;border-radius:12px;background:#10283c}.feature span{color:#65e2ff;font-size:25px;animation:float 3s infinite}.feature:nth-child(2) span{color:#65e8a1;animation-delay:.5s}.feature:nth-child(3) span{color:#ffcc69;animation-delay:1s}button,.back{display:flex;align-items:center;justify-content:center;gap:12px;width:100%;background:linear-gradient(110deg,#087ab9,#20a7da);border:1px solid #69d7ff;border-radius:14px;color:white;padding:20px;font:bold 20px Tahoma,Arial;text-decoration:none;cursor:pointer;box-shadow:0 10px 35px #009be33b}button:hover{filter:brightness(1.15)}small{display:block;color:#9bb7cd;margin-top:16px;line-height:1.8}.footer{border-top:1px solid #24445e;padding-top:16px;color:#91adc5;font-size:13px;display:flex;justify-content:space-between}.error{color:#ffd0a0}@keyframes glow{50%{box-shadow:0 0 85px #00aaff66}}@keyframes float{50%{transform:translateY(-3px)}}@media(max-width:850px){main{padding:20px;gap:20px}.layout{grid-template-columns:1fr;gap:24px}.visual{grid-row:1}.footer{flex-wrap:wrap;gap:10px}}@media(prefers-reduced-motion:reduce){*{animation:none!important}}</style></head><body><main><header class="top"><b>OK / CONTROL CENTER</b><span>بوابة الدخول الآمن</span></header><div class="layout"><section><div class="eyebrow">OK · CENTRAL OPERATIONS</div><h1>مركز القيادة<br>والتحكم المركزي</h1><p>إدارة النشر وحماية المحتوى ومتابعة العمليات من منصة موحدة.</p><div class="features"><div class="feature"><span>➤</span> إدارة النشر</div><div class="feature"><span>⬡</span> الرصد والحماية</div><div class="feature"><span>▥</span> الإحصائيات والتقارير</div></div>__ACTION__<small>مصادقة تلجرام الرسمية · الدخول للحسابات المصرح لها فقط</small></section><div class="visual"><img class="banner" src="data:image/webp;base64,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" alt="OK | مركز إدارة النشر وحماية المحتوى"></div></div><footer class="footer"><span>OK | مركز إدارة النشر وحماية المحتوى</span><span>SECURE ACCESS</span></footer></main></body></html>'
_OK_LOGIN_ACTION = '<form method="post" action="/ok-web/oidc/start"><button type="submit"><svg width="28" height="28" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M22 2 2 10l7 3 3 8 10-19zM9 13l9-7-6 10"/></svg> تسجيل الدخول عبر تلجرام</button></form>'

def _oidc_error(message, status=400):
    action = '<p class="error">'+html.escape(message)+'</p><a class="back" href="/ok-web/login">العودة لتسجيل الدخول</a>'
    return _OKWebHTML(_OK_LOGIN_TEMPLATE.replace('__ACTION__',action), status_code=status, headers={**_OK_WEB_HEADERS,'Referrer-Policy':'same-origin'})

@app.get('/ok-web/login', include_in_schema=False)
async def ok_web_login(request: Request):
    try:
        _web_uid(request)
        return _OKWebRedirect('/ok-web',headers=_OK_WEB_HEADERS)
    except HTTPException:
        pass
    client, secret = _oidc_config()
    if not client or not secret:
        return _oidc_error('لم تكتمل إعدادات المصادقة الرسمية. راجع إدارة النظام.', 503)
    return _OKWebHTML(_OK_LOGIN_TEMPLATE.replace('__ACTION__',_OK_LOGIN_ACTION), headers={**_OK_WEB_HEADERS,'Referrer-Policy':'same-origin'})

@app.post('/ok-web/oidc/start', include_in_schema=False)
async def ok_web_oidc_start(request: Request):
    if request.headers.get('origin') != _WEB_ORIGIN:
        logger.warning('web_oidc_start_origin_rejected missing=%s null=%s', not request.headers.get('origin'), request.headers.get('origin') == 'null')
        return _oidc_error('تعذر بدء المصادقة من هذه الصفحة. عد إلى صفحة الدخول وحاول مجددًا.', 403)
    client, secret = _oidc_config()
    if not client or not secret:
        return _oidc_error('لم تكتمل إعدادات المصادقة.', 503)
    now = time.time()
    for key, value in list(_OIDC_PENDING.items()):
        if value[0] < now: _OIDC_PENDING.pop(key, None)
    if len(_OIDC_PENDING) >= 2048:
        return _oidc_error('النظام مشغول، أعد المحاولة.', 503)
    _OIDC_PENDING.pop(request.cookies.get('ok_oidc_state', ''), None)
    state, verifier = secrets.token_urlsafe(32), secrets.token_urlsafe(48)
    challenge = _oidc_b64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
    _OIDC_PENDING[state] = (now+300, verifier)
    url = _OIDC_ISSUER+'/auth?'+_oidc_query({'client_id':client,'redirect_uri':_OIDC_CALLBACK,'response_type':'code','scope':'openid profile','state':state,'code_challenge':challenge,'code_challenge_method':'S256'})
    response = _OKWebRedirect(url, status_code=303, headers=_OK_WEB_HEADERS)
    response.set_cookie('ok_oidc_state',state,max_age=300,secure=True,httponly=True,samesite='lax',path='/ok-web')
    return response

@app.get('/ok-web/oidc/callback', include_in_schema=False)
async def ok_web_oidc_callback(request: Request):
    state = request.query_params.get('state','')
    cookie = request.cookies.get('ok_oidc_state','')
    if not state or not secrets.compare_digest(state,cookie):
        return _oidc_error('طلب دخول غير صالح أو منتهي.')
    item = _OIDC_PENDING.pop(state,None)
    if not item or item[0] < time.time() or not request.query_params.get('code') or request.query_params.get('error'):
        return _oidc_error('انتهت محاولة الدخول أو تم إلغاؤها.')
    client, secret = _oidc_config()
    try:
        import jwt
        async with _oidc_http.AsyncClient(timeout=12, follow_redirects=False) as http:
            token = await http.post(_OIDC_ISSUER+'/token',auth=(client,secret),data={'grant_type':'authorization_code','code':request.query_params['code'],'redirect_uri':_OIDC_CALLBACK,'client_id':client,'code_verifier':item[1]})
            token.raise_for_status()
            raw = token.json()['id_token']
            header = jwt.get_unverified_header(raw)
            if header.get('alg') != 'RS256' or not header.get('kid'): raise ValueError('algorithm')
            keys = await http.get(_OIDC_ISSUER+'/.well-known/jwks.json')
            keys.raise_for_status()
            key = next(k for k in keys.json()['keys'] if k.get('kid') == header['kid'] and k.get('kty') == 'RSA')
            claims = jwt.decode(raw,jwt.PyJWK.from_dict(key,algorithm='RS256').key,algorithms=['RS256'],audience=client,issuer=_OIDC_ISSUER,options={'require':['exp','iat','sub','id']},leeway=15)
            uid = int(claims['id'])
            if uid <= 0: raise ValueError('identity')
    except Exception as exc:
        logger.warning('web_oidc_failed type=%s',type(exc).__name__)
        return _oidc_error('تعذر التحقق من مصادقة تلجرام. أعد المحاولة.', 401)
    if not _is_security_panel_owner(uid):
        return _oidc_error('هذا الحساب غير مصرح له بالدخول إلى لوحة OK.',403)
    now = time.time()
    _web_revoke(request)
    sid = jwt.encode({'uid':uid,'name':str(claims.get('name',''))[:120], 'picture':str(claims.get('picture') or '')[:900], 'iat':int(now),'exp':int(now)+_WEB_SESSION_TTL,'jti':secrets.token_urlsafe(24),'aud':'ok-web','iss':_WEB_ORIGIN}, _web_session_key(), algorithm='HS256')
    response = _OKWebRedirect('/ok-web',headers=_OK_WEB_HEADERS)
    response.set_cookie('ok_web_session',sid,max_age=_WEB_SESSION_TTL,secure=True,httponly=True,samesite='lax',path='/ok-web')
    response.delete_cookie('ok_oidc_state',path='/ok-web',secure=True,httponly=True,samesite='lax')
    return response

@app.get('/ok-web', include_in_schema=False)
async def ok_web_page(request: Request):
    try: _web_uid(request)
    except HTTPException: return _OKWebRedirect('/ok-web/login',headers=_OK_WEB_HEADERS)
    return _OKWebHTML(_OKWebPath(__file__).with_name('ok_web.html').read_text(encoding='utf-8'),headers=_OK_WEB_HEADERS)

@app.get('/ok-web/api/review-count', include_in_schema=False)
async def ok_web_review_count(request: Request):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    scope = await protection.console.allowed(application.bot, uid, 'decide') | await protection.console.allowed(application.bot, uid, 'execute')
    pending = len(await protection.review_case_rows(application.bot, uid)) if scope else 0
    return _OKWebJSON({'can_review': bool(scope), 'pending': pending}, headers=_OK_WEB_HEADERS)

@app.get('/ok-web/api/status', include_in_schema=False)
async def ok_web_status(request: Request):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    data = await protection.console.projection(application.bot,uid)
    if not data: raise HTTPException(status_code=403)
    scope = {int(cid) for cid in data.get('groups', [])}
    active_ids = {int(cid) for cid in protection.active_group_ids()} - {TG_BACKUP_CHAT_ID}
    if not _is_bot_owner(uid):
        active_ids &= scope
    active = len(active_ids)
    from datetime import timedelta
    today = datetime.now(KSA_TZ).date()
    days = {(today-timedelta(days=i)).isoformat(): [0,0,0] for i in range(6,-1,-1)}
    for _, cid, stamp, _, detected, processed, pending in protection.records.summaries():
        if int(cid) in scope and stamp:
            day = datetime.fromtimestamp(stamp,KSA_TZ).date().isoformat()
            if day in days:
                pair = days[day]; pair[0] += detected; pair[1] += processed; pair[2] += pending

    entry = _web_session(request)
    return _OKWebJSON({'can_manage_supervisors':_is_bot_owner(uid), 'active':active, 'series':sorted(days.items()), 'active_groups':[{'id':cid,'name':protection.group_title(cid)} for cid in sorted(active_ids)], 'can_details':bool(await protection.console.allowed(application.bot,uid,'details')), 'name':entry.get('name') or data.get('delegate_name'), 'role':data.get('delegate_role'), 'can_review':bool(await protection.console.allowed(application.bot,uid,'decide') | await protection.console.allowed(application.bot,uid,'execute')), **{k:data.get(k) for k in ('detected','processed','pending')}},headers=_OK_WEB_HEADERS)


def _web_post_guard(request):
    if request.headers.get('origin') != _WEB_ORIGIN:
        raise HTTPException(status_code=403)
    return _web_uid(request)

@app.post('/ok-web/logout', include_in_schema=False)
async def ok_web_logout(request: Request):
    # Logout must also clear expired or revoked sessions. Keep CSRF protection.
    if request.headers.get("origin") != _WEB_ORIGIN:
        raise HTTPException(status_code=403)
    _web_revoke(request)
    response = _OKWebJSON({'ok':True},headers=_OK_WEB_HEADERS)
    response.delete_cookie('ok_web_session',path='/ok-web',secure=True,httponly=True,samesite='lax')
    return response

def _web_requires_photo(item, sample):
    from group_protection import GroupProtection
    return GroupProtection.case_visual_required(item,sample)


async def _web_review_policy(bot, uid, item):
    cid = item['chat_id']
    plan = protection.review_action_plan(item,uid)
    if not await protection.authorized(bot,uid,cid,group_only=True,capability=plan['capability']):
        return None
    sample = protection.incident_sample(item) or item.get('review_evidence') or {}
    visual = _web_requires_photo(item, sample)
    photo = bool(await _web_photo_id(bot,uid,item)) if visual else False
    if visual and not photo and plan['actions']:
        plan.update(actions=[],reason='visual_evidence_unavailable')
    return {**plan,'sample':sample,'visual':visual,'photo':photo}


@app.get('/ok-web/api/reviews', include_in_schema=False)
async def ok_web_reviews(request: Request):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    bot = application.bot
    scope = await protection.console.allowed(bot,uid,'decide') | await protection.console.allowed(bot,uid,'execute')
    if not scope: raise HTTPException(status_code=403)
    from group_protection import incident_pending
    rows = await protection.review_case_rows(bot,uid)
    result = []
    for row, item, saved in rows:
        if row[1] not in scope: continue
        item = item or await protection.records.incident(bot,row[0],activate=False)
        if not item or item['chat_id'] != row[1] or not incident_pending(item): continue
        policy = await _web_review_policy(bot,uid,item)
        if policy is None: continue
        sample = policy['sample']
        closure = item.get('administrative_closure') or {}
        is_central = uid in BOT_OWNER_IDS or item['chat_id'] in await protection.console.central_scope(bot,uid)
        actor = (closure.get('actor_name') if protection.pending_historical_decision(item) else item.get('actor_name') if item.get('decision') else None) if is_central else None
        result.append({'id':row[0],'proof':item.get('proof'),'group':protection.group_title(item['chat_id']),'sender':item.get('sender_name') or 'غير متاح','reason':decision_explanation(item.get('review_reason') or item.get('category')),'evidence':str(sample.get('text') or sample.get('analysis_text') or 'لا يوجد نص محفوظ')[:1800],
                       'visual':policy['visual'],'photo':policy['photo'],'eligible':bool(policy['actions']),'actions':policy['actions'],
                       'historical':policy['historical'],'prior':policy['prior'],'blocked_reason':policy['reason'],
                       'reporter':item.get('forward_reporter_name'),'reporter_id':item.get('forward_reporter_id'),'actor':actor,'checkpoint_pending':protection.pending_historical_decision(item),'review_level':item.get('review_level')})
        if len(result) >= 20: break
    return _OKWebJSON({'items':result,'pending':sum(1 for row, _, _ in rows if row[1] in scope)},headers=_OK_WEB_HEADERS)


@app.post('/ok-web/api/reviews/{iid}', include_in_schema=False)
async def ok_web_decision(iid: str, request: Request):
    uid = _web_post_guard(request)
    if not _STARTED or _release_locked(): raise HTTPException(status_code=503,detail='service_unavailable')
    body = await request.json()
    if not isinstance(body,dict) or body.get('decision') not in ('safe','violation'): raise HTTPException(status_code=400,detail='bad_decision')
    bot = application.bot
    rows = await protection.review_case_rows(bot,uid)
    row = next((r for r,_,_ in rows if r[0]==iid),None)
    if not row: raise HTTPException(status_code=409,detail='case_not_pending')
    item = await protection.records.incident(bot,iid,activate=False)
    if not item or item['chat_id'] != row[1]: raise HTTPException(status_code=404,detail='case_not_found')
    policy = await _web_review_policy(bot,uid,item)
    if policy is None: raise HTTPException(status_code=403,detail='insufficient_scope')
    if item.get('proof') != body.get('proof'): raise HTTPException(status_code=409,detail='source_proof_changed')
    if body['decision'] not in policy['actions']: raise HTTPException(status_code=409,detail=policy['reason'] or 'decision_not_eligible')
    prior = policy['prior']
    historical = policy['historical']
    item = await protection.records.incident(bot,iid)
    if not item or item['chat_id'] != row[1] or item.get('proof') != body.get('proof') or item.get('decision') != prior:
        raise HTTPException(status_code=409,detail='case_changed')
    # Recheck permissions, evidence and route after archive activation; the engine
    # rechecks the canonical record under its decision lock.
    policy = await _web_review_policy(bot,uid,item)
    if policy is None: raise HTTPException(status_code=403,detail='insufficient_scope')
    if body['decision'] not in policy['actions'] or historical != policy['historical']:
        raise HTTPException(status_code=409,detail=policy['reason'] or 'case_changed')
    if historical:
        count,reason = await protection.close_historical_batch(bot,uid,[(iid,item['proof'])],verdict=body['decision'], channel='web', defer=True)
        ok = bool(count) and reason == 'remote_committed'
    else:
        ok = bool(await protection.decide(bot,item,body['decision'],uid,retry_partial=bool(prior), channel='web'))
        item = (protection.state() or {}).get('incidents',{}).get(iid,item)
        protection.queue_review_refresh(bot,item)
        reason = item.get('status') or 'decision_unconfirmed'
    return _OKWebJSON({'recorded':ok,'historical':historical,'complete':bool(ok and (historical or protection.review_complete(item))),
                       'result':reason,'checkpoint_pending':reason=='checkpoint_queued','status':item.get('status'),'actions':item.get('results',{})},headers=_OK_WEB_HEADERS)


from fastapi.responses import Response as _OKWebResponse
async def _web_photo_id(bot,uid,item):
    import semantic_analysis
    sample = protection.incident_sample(item) or {}
    evidence = getattr(protection,'review_photos',{}).get(f"{item['chat_id']}:{item['message_id']}")
    photo = evidence[1] if evidence and evidence[0] == item.get('proof') else item.get('review_photo_id')
    if not photo or (not item.get('review_photo_id') and (item.get('source') or {}).get('proof') != item.get('proof')): return None
    if semantic_analysis.free_visual_child_hold(sample.get('text','')) or 'sexual/minors' in (sample.get('free_ai_scores') or {}): return None
    capability = 'decide' if protection.historical_source_missing(item) or item.get('target_is_admin') or not item.get('decision') else 'execute'
    if item['chat_id'] not in await protection.console.allowed(bot,uid,'details') or not await protection.authorized(bot,uid,item['chat_id'],group_only=True,capability=capability): return None
    return photo

@app.get('/ok-web/api/photo/{iid}',include_in_schema=False)
async def ok_web_photo(iid:str,request:Request):
    uid = _web_uid(request); bot = application.bot
    if not _STARTED: raise HTTPException(status_code=503)
    rows = await protection.review_case_rows(bot,uid)
    if not any(row[0]==iid for row,_,_ in rows): raise HTTPException(status_code=404)
    item = await protection.records.incident(bot,iid,activate=False)
    photo = await _web_photo_id(bot,uid,item) if item else None
    if not photo: raise HTTPException(status_code=404)
    f = await bot.get_file(photo)
    if not f.file_size or f.file_size > 5*1024*1024: raise HTTPException(status_code=413)
    raw = bytes(await f.download_as_bytearray())
    if not raw.startswith(b'\xff\xd8\xff'): raise HTTPException(status_code=415)
    return _OKWebResponse(raw,media_type='image/jpeg',headers=_OK_WEB_HEADERS)

@app.get('/ok-web/api/security/groups/{cid}', include_in_schema=False)
async def ok_web_group_detail(cid: int, request: Request):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    bot = application.bot
    scope = await protection.console.allowed(bot, uid, 'live')
    if not scope:
        scope = await protection.console.allowed(bot, uid, 'details')
    if cid not in scope or cid == TG_BACKUP_CHAT_ID:
        raise HTTPException(status_code=404)
    rows = [r for r in protection.records.summaries() if r[1] == cid]
    restrictions = (protection.state() or {}).get('restrictions', {}).values()
    restricted = {r.get('user_id') for r in restrictions if r.get('chat_id') == cid and r.get('restriction_confirmed') is True and r.get('status') not in ('restored', 'externally_changed') and r.get('user_id')}
    stamp = max((r[2] for r in rows), default=0)
    details = cid in await protection.console.allowed(bot, uid, 'details')
    return _OKWebJSON({'name': protection.group_title(cid), 'active': cid in protection.active_group_ids(), 'mode': protection.mode_label(cid), 'detected': sum(r[4] for r in rows), 'processed': sum(r[5] for r in rows), 'pending': sum(r[6] for r in rows), 'restricted': len(restricted), 'last': datetime.fromtimestamp(stamp,KSA_TZ).isoformat() if stamp else None, 'can_details': details}, headers=_OK_WEB_HEADERS)


@app.get('/ok-web/api/security/groups/{cid}/report', include_in_schema=False)
async def ok_web_group_report(cid: int, request: Request, start: str, end: str, part: int = 0, from_time: str = "00:00", to_time: str = "23:59"):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    bot = application.bot
    if cid == TG_BACKUP_CHAT_ID or cid not in await protection.console.allowed(bot, uid, 'details') or not await protection.authorized(bot, uid, cid, group_only=True, capability='details'):
        raise HTTPException(status_code=403)
    # Identity-bearing exports require central security authority for this group.
    if uid not in BOT_OWNER_IDS and cid not in await protection.console.central_scope(bot, uid):
        raise HTTPException(status_code=403)
    def identity(actor_id, name=None):
        if actor_id is None and not name:
            return 'غير موثق'
        label = protection.actor_name(actor_id, name)
        role = _owner_display_role(actor_id) if actor_id is not None else ''
        if actor_id == 0:
            role = 'آلي'
        if not role and actor_id is not None:
            grant = _admin_delegates().get(str(actor_id), {})
            if isinstance(grant, dict) and grant.get('active') and grant.get('protection_central', True):
                role = 'مشرف تنفيذي (الصفة الحالية)'
        return label + (' | ' + role if role else ' | الصفة غير موثقة')
    try:
        first = datetime.strptime(start, '%Y-%m-%d').replace(tzinfo=KSA_TZ)
        last = datetime.strptime(end, '%Y-%m-%d').replace(tzinfo=KSA_TZ)
        days = (last-first).days
        if not 0 <= days <= 6 or part < 0: raise ValueError()
        ft = datetime.strptime(from_time, "%H:%M")
        tt = datetime.strptime(to_time, "%H:%M")
        first = first.replace(hour=ft.hour, minute=ft.minute)
        last = last.replace(hour=tt.hour, minute=tt.minute)
        if last < first: raise ValueError()
    except (ValueError, OverflowError):
        raise HTTPException(status_code=400)
    rows = sorted((r for r in protection.records.summaries() if r[1] == cid and not r[6] and first.timestamp() <= r[2] < last.timestamp()+60), key=lambda r:r[2], reverse=True)
    items = []
    for iid, _, stamp, mid, detected, processed, pending in rows[part*30:part*30+30]:
        item = await protection.records.incident(bot, iid, activate=False) or {}
        if item.get('chat_id') != cid:
            items.append({'date':datetime.fromtimestamp(stamp,KSA_TZ).isoformat(),'verdict':'غير متاح','outcome':'تعذر استرجاع التفاصيل','channel':''})
            continue
        closure = item.get('administrative_closure') or {}
        closed = closure.get('remote_confirmed') is True and closure.get('phase') == 'committed'
        verdict = closure.get('verdict') if closed else item.get('corrected_decision') or item.get('decision')
        sample = protection.incident_sample(item) or item.get('review_evidence') or {}
        correction = (item.get('corrections') or [{}])[-1] if item.get('corrected_decision') and not closed else {}
        pending_closure = protection.pending_historical_decision(item)
        actor_id = closure.get('actor_id') if closed or pending_closure else correction.get('actor_id') if correction else item.get('actor_id')
        actor_name = closure.get('actor_name') if closed or pending_closure else None if correction else item.get('actor_name')
        decided = closure.get('at') if closed or pending_closure else correction.get('at') if correction else item.get('decided_at')
        reporter_names = item.get('forward_reporter_names') or {}
        reporters = [identity(k, v) for k,v in reporter_names.items() if str(k).isdigit()] if isinstance(reporter_names, dict) else []
        if not reporters and (item.get('forward_reporter_id') or item.get('forward_reporter_name')):
            reporters = [identity(item.get('forward_reporter_id'), item.get('forward_reporter_name'))]
        execution_id = item.get('execution_actor_id')
        execution_name = item.get('execution_actor_name')
        executor = 'لا تنفيذ جديد' if closed or pending_closure else identity(execution_id, execution_name) if execution_id is not None or execution_name else 'غير موثق'
        decision_date = datetime.fromtimestamp(decided,KSA_TZ).isoformat() if isinstance(decided,(int,float)) and decided > 0 else None
        items.append({'date':datetime.fromtimestamp(stamp,KSA_TZ).isoformat(),'sender':item.get('sender_name') or '', 'reporter':'؛ '.join(reporters) or 'غير موثق', 'actor':identity(actor_id, actor_name), 'executor':executor, 'decision_date':decision_date, 'evidence':str(sample.get('text') or sample.get('analysis_text') or '')[:4000], 'verdict':verdict, 'outcome':'طلب اعتماد لم يتأكد حفظه الخارجي؛ لا عقوبة جديدة' if pending_closure else 'اعتماد إداري دون عقوبة جديدة' if closed else ' | '.join(protection.verified_action_summary(item)) if verdict == 'violation' else 'لا توجد عقوبة مثبتة لهذا القرار', 'channel':closure.get('channel') if closed or pending_closure else None if correction else item.get('decision_channel')})
    return _OKWebJSON({'group':protection.group_title(cid),'start':start,'end':end,'from_time':from_time,'to_time':to_time,'part':part,'total':len(rows),'items':items,'issued_by':identity(uid), 'issued':datetime.now(KSA_TZ).isoformat()},headers=_OK_WEB_HEADERS)


@app.get('/ok-web/api/records',include_in_schema=False)
async def ok_web_records(request:Request,page:int=0,group_id:int|None=None):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    scope = await protection.console.allowed(application.bot,uid,'details')
    if not scope: raise HTTPException(status_code=403)
    rows = sorted((r for r in protection.records.summaries() if r[1] in scope and not r[6] and (group_id is None or r[1] == group_id)),key=lambda r:r[2],reverse=True)
    page=max(0,page); items=[]
    for iid,cid,stamp,mid,d,p,n in rows[page*20:page*20+20]:
        item = await protection.records.incident(application.bot,iid,activate=False) or {}
        closure = item.get('administrative_closure') or {}
        items.append({'id':iid,'group':protection.group_title(cid),'date':datetime.fromtimestamp(stamp,KSA_TZ).isoformat(),'detected':d,'processed':p,'verdict':closure.get('verdict') if closure.get('remote_confirmed') is True and closure.get('phase') == 'committed' else item.get('corrected_decision') or item.get('decision'),'channel':closure.get('channel') if closure.get('remote_confirmed') else item.get('decision_channel')})
    return _OKWebJSON({'items':items,'total':len(rows)},headers=_OK_WEB_HEADERS)


@app.get('/ok-web/api/records/{iid}', include_in_schema=False)
async def ok_web_record_detail(iid: str, request: Request):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    bot = application.bot
    scope = await protection.console.allowed(bot, uid, 'details')
    row = next((r for r in protection.records.summaries() if r[0] == iid and r[1] in scope), None)
    if not row: raise HTTPException(status_code=404)
    item = await protection.records.incident(bot, iid, activate=False)
    if not item or item.get('chat_id') != row[1] or not await protection.authorized(bot, uid, row[1], group_only=True, capability='details'):
        raise HTTPException(status_code=404)
    sample = protection.incident_sample(item) or item.get('review_evidence') or {}
    closure = item.get('administrative_closure') or {}
    closed = closure.get('remote_confirmed') is True and closure.get('phase') == 'committed'
    pending_closure = protection.pending_historical_decision(item)
    is_central = uid in BOT_OWNER_IDS or row[1] in await protection.console.central_scope(bot, uid)
    verdict = closure.get('verdict') if closed else item.get('corrected_decision') or item.get('decision')
    from group_protection import departed_case_closed
    outcome = 'طلب اعتماد لم يتأكد حفظه الخارجي؛ لا عقوبة جديدة' if pending_closure else 'اعتماد إداري دون عقوبة جديدة' if closed else ' | '.join(protection.verified_action_summary(item)) if verdict == 'violation' else 'لا توجد عقوبة مثبتة لهذا القرار'
    return _OKWebJSON({'id':iid, 'group':protection.group_title(row[1]), 'sender':item.get('sender_name') or 'غير متاح', 'reporter':item.get('forward_reporter_name'), 'reporter_id':item.get('forward_reporter_id'), 'actor':(closure.get('actor_name') if closed or pending_closure else item.get('actor_name')) if is_central else None, 'evidence':str(sample.get('text') or sample.get('analysis_text') or 'لا يوجد نص محفوظ')[:4000], 'reason':decision_explanation(item.get('review_reason') or item.get('category')), 'verdict':verdict, 'outcome':outcome, 'date':datetime.fromtimestamp(row[2],KSA_TZ).isoformat(), 'channel':closure.get('channel') if closed or pending_closure else item.get('decision_channel'), 'pending':bool(row[6]) and not departed_case_closed(item), 'internal_export': is_central},headers=_OK_WEB_HEADERS)

@app.get('/ok-web/api/historical', include_in_schema=False)
async def ok_web_historical(request: Request, page: int = 0):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    bot = application.bot
    scope = await protection.console.allowed(bot, uid, 'details')
    if not scope: raise HTTPException(status_code=403)
    rows = await protection.historical_review_cases(bot, uid)
    items = []
    for iid, proof in rows:
        item = await protection.records.incident(bot, iid, activate=False)
        if not item or item['chat_id'] not in scope: continue
        sample = protection.incident_sample(item) or item.get('review_evidence') or {}
        items.append({'id':iid,'proof':proof,'group':protection.group_title(item['chat_id']), 'sender':item.get('sender_name') or 'غير متاح','evidence':str(sample.get('text') or sample.get('analysis_text') or 'لا يوجد نص محفوظ')[:1800], 'prior':item.get('decision') or ((item.get('administrative_closure') or {}).get('verdict') if protection.pending_historical_decision(item) else None), 'can_decide':await protection.authorized(bot,uid,item['chat_id'],group_only=True,capability='decide')})
    page=max(0,page)
    return _OKWebJSON({'items':items[page*20:page*20+20],'total':len(items)},headers=_OK_WEB_HEADERS)

@app.post('/ok-web/api/historical', include_in_schema=False)
async def ok_web_historical_apply(request: Request):
    uid = _web_post_guard(request)
    if not _STARTED or _release_locked(): raise HTTPException(status_code=503)
    body = await request.json()
    if not isinstance(body,dict) or body.get('decision') not in ('safe','violation') or not isinstance(body.get('items'),list) or not 1 <= len(body['items']) <= 20: raise HTTPException(status_code=400)
    bot = application.bot
    scope = await protection.console.allowed(bot,uid,'details')
    if not scope: raise HTTPException(status_code=403)
    allowed = dict(await protection.historical_review_cases(bot,uid))
    snapshot = []
    for entry in body['items']:
        if not isinstance(entry,dict) or not isinstance(entry.get('id'),str): raise HTTPException(status_code=400)
        iid=entry['id']
        if iid not in allowed or allowed[iid] != entry.get('proof'): raise HTTPException(status_code=409)
        item=await protection.records.incident(bot,iid,activate=False)
        if not item or item['chat_id'] not in scope or not await protection.authorized(bot,uid,item['chat_id'],group_only=True,capability='decide'): raise HTTPException(status_code=403)
        prior = item.get('decision') or ((item.get('administrative_closure') or {}).get('verdict') if protection.pending_historical_decision(item) else None)
        if prior and prior != body['decision']: raise HTTPException(status_code=409,detail='decision_not_eligible')
        if (iid,allowed[iid]) not in snapshot: snapshot.append((iid,allowed[iid]))
    count, result = await protection.close_historical_batch(bot,uid,snapshot,verdict=body['decision'], channel='web', defer=True)
    return _OKWebJSON({'count':count if result=='remote_committed' else 0,'queued':count if result=='checkpoint_queued' else 0,'total':len(snapshot),'result':result},headers=_OK_WEB_HEADERS)

@app.get('/ok-web/api/avatar', include_in_schema=False)
async def ok_web_avatar(request: Request):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    from urllib.parse import urlsplit
    now = time.time()
    cached = _WEB_AVATARS.get(uid)
    if cached and cached[0] > now:
        return _OKWebResponse(cached[1],media_type=cached[2],headers=_OK_WEB_HEADERS)
    def remember(raw, kind):
        if len(_WEB_AVATARS) >= 128:
            _WEB_AVATARS.pop(next(iter(_WEB_AVATARS)), None)
        _WEB_AVATARS[uid] = (now+3600, raw, kind)
        return _OKWebResponse(raw,media_type=kind,headers=_OK_WEB_HEADERS)
    picture = _web_session(request).get('picture','')
    try:
        url = urlsplit(picture)
        if url.scheme == 'https' and url.hostname in {'t.me','telegram.org','cdn.telegram.org','cdn4.telesco.pe','cdn5.telesco.pe','cdn1.telesco.pe','cdn2.telesco.pe','cdn3.telesco.pe'} and not url.username and not url.password and url.port in (None,443):
            async with _oidc_http.AsyncClient(timeout=5,follow_redirects=False) as http:
                async with http.stream('GET',picture) as r:
                    if r.status_code == 200:
                        raw = bytearray()
                        async for chunk in r.aiter_bytes():
                            raw.extend(chunk)
                            if len(raw)>1024*1024: raise ValueError('size')
                        if raw.startswith(b'\xff\xd8\xff'): return remember(bytes(raw),'image/jpeg')
                        if raw.startswith(b'\x89PNG\r\n\x1a\n'): return remember(bytes(raw),'image/png')
                        if raw[:4]==b'RIFF' and raw[8:12]==b'WEBP': return remember(bytes(raw),'image/webp')
    except Exception as exc:
        logger.info('web_avatar_oidc_unavailable type=%s',type(exc).__name__)
    try:
        photos = await application.bot.get_user_profile_photos(uid, limit=1)
        if not photos.photos: raise HTTPException(status_code=404)
        photo = max((p for p in photos.photos[0] if not p.file_size or p.file_size <= 1024*1024), key=lambda p: p.width*p.height, default=None)
        if photo is None: raise HTTPException(status_code=404)
        f = await application.bot.get_file(photo.file_id)
        if f.file_size and f.file_size > 1024*1024: raise HTTPException(status_code=404)
        raw = bytes(await f.download_as_bytearray())
        if len(raw) > 1024*1024 or not raw.startswith(b'\xff\xd8\xff'): raise HTTPException(status_code=404)
        return remember(raw,'image/jpeg')
    except HTTPException: raise
    except Exception as exc:
        logger.info('web_avatar_bot_unavailable type=%s',type(exc).__name__)
        raise HTTPException(status_code=503)

@app.get('/ok-web/api/supervisors', include_in_schema=False)
async def ok_web_supervisors(request: Request):
    uid = _web_uid(request)
    if not _is_bot_owner(uid):
        raise HTTPException(status_code=403)
    if not _STARTED:
        raise HTTPException(status_code=503)
    console = protection.console
    grants = console.grants()
    delegates = _admin_delegates()
    staff = {str(x) for x in global_settings.get('ok_support_staff', [])}
    items = []
    for key in sorted(set(grants) | set(delegates), key=str):
        if not str(key).isdigit() or _is_bot_owner(key):
            continue
        grant = grants.get(key, {})
        delegate = delegates.get(key, {})
        if not (grant.get('active') or delegate.get('active')):
            continue
        target = int(key)
        scopes = {cap: await console.allowed(application.bot, target, cap) for cap in ('live','details','decide','execute')}
        groups = [{'name': protection.group_title(cid), 'caps': [cap for cap, ids in scopes.items() if cid in ids]} for cid in sorted(set().union(*scopes.values()))]
        items.append({'id':target,'name':protection.actor_name(target),'web_access':_is_security_panel_owner(target),'support':str(key) in staff,'groups':groups})
    return _OKWebJSON({'items':items},headers=_OK_WEB_HEADERS)
