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
application = ApplicationBuilder().token(TOKEN).build()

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
    return isinstance(grant, dict) and grant.get("active") is True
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
    if await protection.console.input(update, context):
        return
    if await _support_input(update, context):
        return
    if await protection.private_input(update, context):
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
    protection.received_update(update, received_at)
    await application.update_queue.put(update)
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
        members = await context.bot.get_chat_administrators(chat_id)
        known_chats_admins[chat_id] = {m.user.id: m.user.full_name for m in members}
    except TelegramError:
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
        return await bot.send_document(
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
        filters.ChatType.PRIVATE & filters.TEXT & filters.Regex(r"(?i)^\s*ox\s*$"),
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
                & (filters.Regex(OK_ADMIN_SECRET_REGEX) | filters.Regex(OK_ONLY_REGEX))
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
                _protection_rearm_tick, interval=30, first=30,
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


async def _log_operational_heartbeat(context=None):
    """Lightweight periodic proof that the event loop and webhook service are alive."""
    try:
        logger.info("ok_runtime_heartbeat state=%s service=%s", "ready" if _STARTED else "starting", "webhook")
        if _STARTED:
            _security_record_reconciliation()
    except Exception:
        pass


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
_WEB_SESSIONS = {}
_WEB_ORIGIN = 'https://puok2030.onrender.com'

def _web_uid(request):
    entry = _WEB_SESSIONS.get(request.cookies.get('ok_web_session',''))
    if not entry or entry[1] < time.time() or not _is_security_panel_owner(entry[0]):
        raise HTTPException(status_code=401)
    return entry[0]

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

_OK_LOGIN_TEMPLATE = '<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>OK | تسجيل الدخول الآمن</title><link rel="icon" href="/ok-web/assets/nook.jpg"><style>\n*{box-sizing:border-box}body{margin:0;min-height:100vh;background:radial-gradient(ellipse at top,#14385b,#071222 65%);color:#eef7ff;font-family:Tahoma,Arial,sans-serif;text-align:center;padding:28px 18px}main{max-width:1100px;margin:auto} .banner{width:100%;display:block;border-radius:24px;border:1px solid #38bdf8;box-shadow:0 0 36px #149fe74d;animation:glow 5s ease-in-out infinite}h1{font-size:clamp(25px,4vw,42px);margin:26px 0 10px}p{font-size:clamp(16px,2vw,20px);line-height:1.8;color:#b9d5e9}.features{display:flex;flex-wrap:wrap;justify-content:center;gap:12px;margin:22px 0}.feature{background:#102b43;border:1px solid #265b79;border-radius:14px;padding:15px 20px;font-size:17px}.feature span{display:inline-block;color:#57dfff;animation:float 3s ease-in-out infinite}.feature:nth-child(2) span{animation-delay:.5s}.feature:nth-child(3) span{animation-delay:1s}button,.back{display:inline-flex;align-items:center;justify-content:center;gap:12px;background:linear-gradient(120deg,#087dbb,#229ed9);color:white;border:1px solid #70d9ff;border-radius:15px;padding:19px 35px;font:bold 21px Tahoma,Arial;cursor:pointer;text-decoration:none;min-width:min(100%,340px);box-shadow:0 8px 30px #009fe34d}button:hover{filter:brightness(1.15)}button:focus-visible,a:focus-visible{outline:3px solid white;outline-offset:4px}small{display:block;color:#9bb7cd;margin:20px 0;font-size:14px}.error{color:#ffd0a0}@keyframes glow{50%{box-shadow:0 0 55px #149fe788}}@keyframes float{50%{transform:translateY(-4px)}}@media(prefers-reduced-motion:reduce){*{animation:none!important}}@media(max-width:600px){body{padding:15px 12px}.banner{border-radius:14px}.feature{padding:10px;font-size:14px}button{font-size:18px;padding:16px}}\n</style></head><body><main><img class="banner" src="/ok-web/assets/OK_WELCOME_2026.webp" alt="OK | مركز إدارة النشر وحماية المحتوى"><h1>مركز القيادة والتحكم المركزي</h1><p>منصة موحدة لإدارة النشر والرصد وحماية المحتوى ومتابعة العمليات والتقارير.</p><div class="features"><div class="feature"><span>◈</span> إدارة النشر</div><div class="feature"><span>⬡</span> الرصد والحماية</div><div class="feature"><span>▥</span> الإحصائيات والتقارير</div></div>__ACTION__<small>مصادقة تلجرام الرسمية • الدخول للحسابات المصرح لها فقط</small></main></body></html>'
_OK_LOGIN_ACTION = '<form method="post" action="/ok-web/oidc/start"><button type="submit"><svg width="28" height="28" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M22 2 2 10l7 3 3 8 10-19zM9 13l9-7-6 10"/></svg> تسجيل الدخول عبر تلجرام</button></form>'

def _oidc_error(message, status=400):
    action = '<p class="error">'+html.escape(message)+'</p><a class="back" href="/ok-web/login">العودة لتسجيل الدخول</a>'
    return _OKWebHTML(_OK_LOGIN_TEMPLATE.replace('__ACTION__',action), status_code=status, headers={**_OK_WEB_HEADERS,'Referrer-Policy':'same-origin'})

@app.get('/ok-web/login', include_in_schema=False)
async def ok_web_login(request: Request):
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
    for key, entry in list(_WEB_SESSIONS.items()):
        if entry[1] < now: _WEB_SESSIONS.pop(key,None)
    _WEB_SESSIONS.pop(request.cookies.get('ok_web_session',''),None)
    sid = secrets.token_urlsafe(32)
    _WEB_SESSIONS[sid] = (uid,now+3600,str(claims.get('name',''))[:120])
    response = _OKWebRedirect('/ok-web',headers=_OK_WEB_HEADERS)
    response.set_cookie('ok_web_session',sid,max_age=3600,secure=True,httponly=True,samesite='lax',path='/ok-web')
    response.delete_cookie('ok_oidc_state',path='/ok-web',secure=True,httponly=True,samesite='lax')
    return response

@app.get('/ok-web', include_in_schema=False)
async def ok_web_page(request: Request):
    try: _web_uid(request)
    except HTTPException: return _OKWebRedirect('/ok-web/login',headers=_OK_WEB_HEADERS)
    return _OKWebHTML(_OKWebPath(__file__).with_name('ok_web.html').read_text(encoding='utf-8'),headers=_OK_WEB_HEADERS)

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

    entry = _WEB_SESSIONS[request.cookies.get('ok_web_session','')]
    return _OKWebJSON({'can_manage_supervisors':_is_bot_owner(uid), 'active':active, 'series':sorted(days.items()), 'active_groups':[{'id':cid,'name':protection.group_title(cid)} for cid in sorted(active_ids)], 'can_details':bool(await protection.console.allowed(application.bot,uid,'details')), 'name':entry[2] if len(entry)>2 and entry[2] else data.get('delegate_name'), 'role':data.get('delegate_role'), 'can_review':bool(await protection.console.allowed(application.bot,uid,'decide')), **{k:data.get(k) for k in ('detected','processed','pending')}},headers=_OK_WEB_HEADERS)


def _web_post_guard(request):
    if request.headers.get('origin') != _WEB_ORIGIN:
        raise HTTPException(status_code=403)
    return _web_uid(request)

@app.post('/ok-web/logout', include_in_schema=False)
async def ok_web_logout(request: Request):
    # Logout must also clear expired or revoked sessions. Keep CSRF protection.
    if request.headers.get("origin") != _WEB_ORIGIN:
        raise HTTPException(status_code=403)
    _WEB_SESSIONS.pop(request.cookies.get('ok_web_session',''),None)
    response = _OKWebJSON({'ok':True},headers=_OK_WEB_HEADERS)
    response.delete_cookie('ok_web_session',path='/ok-web',secure=True,httponly=True,samesite='lax')
    return response

@app.get('/ok-web/api/reviews', include_in_schema=False)
async def ok_web_reviews(request: Request):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    bot = application.bot
    scope = await protection.console.allowed(bot,uid,'decide')
    if not scope: raise HTTPException(status_code=403)
    rows = await protection.review_case_rows(bot,uid)
    result = []
    for row, item, saved in rows[:20]:
        if row[1] not in scope: continue
        item = item or await protection.records.incident(bot,row[0],activate=False)
        if not item or not await protection.authorized(bot,uid,item['chat_id'],group_only=True,capability='decide'): continue
        sample = protection.incident_sample(item) or item.get('review_evidence') or {}
        visual = bool(sample.get('attachments') or item.get('review_photo_id'))
        eligible = bool(item.get('proof') and not item.get('decision') and not item.get('corrected_decision') and not (item.get('administrative_closure') or {}).get('verdict') and (not visual or bool(await _web_photo_id(bot,uid,item))) and (protection.mode(item['chat_id']) != 'OFF' or protection.historical_source_missing(item)))
        result.append({'id':row[0],'proof':item.get('proof'),'group':protection.group_title(item['chat_id']),'sender':item.get('sender_name') or 'غير متاح','reason':decision_explanation(item.get('review_reason') or item.get('category')),'evidence':str(sample.get('text') or sample.get('analysis_text') or 'لا يوجد نص محفوظ')[:1800],'visual':visual,'photo':bool(await _web_photo_id(bot,uid,item)) if visual else False,'eligible':eligible})
    return _OKWebJSON({'items':result},headers=_OK_WEB_HEADERS)

@app.post('/ok-web/api/reviews/{iid}', include_in_schema=False)
async def ok_web_decision(iid: str, request: Request):
    uid = _web_post_guard(request)
    if not _STARTED or _release_locked(): raise HTTPException(status_code=503)
    body = await request.json()
    if not isinstance(body,dict) or body.get('decision') not in ('safe','violation'): raise HTTPException(status_code=400)
    bot = application.bot
    rows = await protection.review_case_rows(bot,uid)
    row = next((r for r,_,_ in rows if r[0]==iid),None)
    if not row: raise HTTPException(status_code=409)
    if row[1] not in await protection.console.allowed(bot,uid,'decide'): raise HTTPException(status_code=403)
    item = await protection.records.incident(bot,iid,activate=False)
    if not item or not await protection.authorized(bot,uid,item['chat_id'],group_only=True,capability='decide'): raise HTTPException(status_code=403)
    sample = protection.incident_sample(item) or item.get('review_evidence') or {}
    if not item.get('proof') or item['proof'] != body.get('proof') or item.get('decision') or item.get('corrected_decision') or (item.get('administrative_closure') or {}).get('verdict'): raise HTTPException(status_code=409)
    if (sample.get('attachments') or item.get('review_photo_id')) and not await _web_photo_id(bot,uid,item): raise HTTPException(status_code=409)
    if protection.mode(item['chat_id']) == 'OFF' and not protection.historical_source_missing(item): raise HTTPException(status_code=409)
    item = await protection.records.incident(bot,iid)
    if not item or item.get('proof') != body.get('proof') or item.get('decision') or item.get('corrected_decision'): raise HTTPException(status_code=409)
    if item.get('target_is_admin') or protection.historical_source_missing(item):
        count,_ = await protection.close_historical_batch(bot,uid,[(iid,item['proof'])],verdict=body['decision'])
        ok = bool(count)
    else:
        ok = bool(await protection.decide(bot,item,body['decision'],uid))
        protection.queue_review_refresh(bot,item)
    return _OKWebJSON({'recorded':ok},headers=_OK_WEB_HEADERS)


from fastapi.responses import Response as _OKWebResponse
async def _web_photo_id(bot,uid,item):
    import semantic_analysis
    sample = protection.incident_sample(item) or {}
    evidence = getattr(protection,'review_photos',{}).get(f"{item['chat_id']}:{item['message_id']}")
    photo = evidence[1] if evidence and evidence[0] == item.get('proof') else item.get('review_photo_id')
    if not photo or (not item.get('review_photo_id') and (item.get('source') or {}).get('proof') != item.get('proof')): return None
    if semantic_analysis.free_visual_child_hold(sample.get('text','')) or 'sexual/minors' in (sample.get('free_ai_scores') or {}): return None
    if item['chat_id'] not in await protection.console.allowed(bot,uid,'details') or not await protection.authorized(bot,uid,item['chat_id'],group_only=True,capability='decide'): return None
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

@app.get('/ok-web/api/records',include_in_schema=False)
async def ok_web_records(request:Request,page:int=0):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    scope = await protection.console.allowed(application.bot,uid,'details')
    if not scope: raise HTTPException(status_code=403)
    rows = sorted((r for r in protection.records.summaries() if r[1] in scope and not r[6]),key=lambda r:r[2],reverse=True)
    page=max(0,page); items=[]
    for iid,cid,stamp,mid,d,p,n in rows[page*20:page*20+20]:
        items.append({'group':protection.group_title(cid),'date':datetime.fromtimestamp(stamp,KSA_TZ).isoformat(),'detected':d,'processed':p})
    return _OKWebJSON({'items':items,'total':len(rows)},headers=_OK_WEB_HEADERS)


@app.get('/ok-web/api/avatar', include_in_schema=False)
async def ok_web_avatar(request: Request):
    uid = _web_uid(request)
    if not _STARTED: raise HTTPException(status_code=503)
    try:
        photos = await application.bot.get_user_profile_photos(uid, limit=1)
        if not photos.photos: raise HTTPException(status_code=404)
        f = await application.bot.get_file(photos.photos[0][0].file_id)
        if not f.file_size or f.file_size > 1024*1024: raise HTTPException(status_code=404)
        raw = bytes(await f.download_as_bytearray())
        if not raw.startswith(b'\xff\xd8\xff'): raise HTTPException(status_code=404)
        return _OKWebResponse(raw,media_type='image/jpeg',headers=_OK_WEB_HEADERS)
    except HTTPException: raise
    except Exception: raise HTTPException(status_code=404)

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
