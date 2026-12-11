"""Isolated, opt-in moderation. Never opens URLs, downloads or executes media.

Only an exact, substantial approved example plus corroborating context can be
confirmed. Similarity, repetition and general phrases are review signals only.
State lives inside the bot's existing global_settings/Telegram checkpoint.
"""

import asyncio
import copy
import html
from collections import OrderedDict
from dataclasses import dataclass
import hashlib
import time
import unicodedata
import re
from functools import lru_cache
import adaptive_protection as adaptive


PERMISSIONS = (
    "can_send_messages",
    "can_send_audios",
    "can_send_documents",
    "can_send_photos",
    "can_send_videos",
    "can_send_video_notes",
    "can_send_voice_notes",
    "can_send_polls",
    "can_send_other_messages",
    "can_add_web_page_previews",
    "can_change_info",
    "can_invite_users",
    "can_pin_messages",
    "can_manage_topics",
)
TRANSLATE = str.maketrans("أإآٱىؤئةکیکلАаОоЕеСсРрХх", "اااايويهكيكلAaOoEeCcPpXx")
MAX_MODELS = 500
MODE_LABELS = {
    "OFF": "الحماية متوقفة",
    "MONITOR": "المراقبة مفعلة",
    "ENFORCE": "الحماية نشطة",
}
HUMAN_LABELS = {
    "safe": "رسالة سليمة",
    "suspect": "تحتاج مراجعة",
    "confirmed": "مخالفة مؤكدة",
    "violation": "مخالفة معتمدة",
    "review_only": "بانتظار مراجعة المشرف",
    "monitor_no_action": "سُجلت وحُفظ التعلم دون حذف أو تقييد",
    "off_no_action": "الحماية متوقفة دون إجراء أو تعلم جديد",
    "safe_no_action": "اعتمدت سليمة دون إجراء",
    "processing": "قيد المعالجة",
    "restricted_deleted": "تأكد الحذف وتقييد الإرسال",
    "restricted": "تأكد تقييد الإرسال",
    "restricted_delete_unconfirmed": "تأكد التقييد ولم يتأكد الحذف",
    "deleted_existing_restriction": "تأكد الحذف مع إبقاء القيد السابق",
    "action_uncertain": "نتيجة الإجراء غير مؤكدة",
    "missing_bot_rights": "صلاحيات البوت غير كافية",
    "previous_permissions_unavailable": "تعذر التحقق من الصلاحيات السابقة",
    "restored": "استعيدت الصلاحيات",
    "pending": "بانتظار المراجعة",
    "learned_exact": "نموذج مطابق متعلم",
    "approved": "قاعدة معتمدة",
    "disabled": "معطلة",
    "deleted": "محذوفة",
    "legacy_review_required": "تحتاج مراجعة الإدارة",
    "approve": "اعتماد",
    "disable": "تعطيل",
    "delete": "حذف",
    "undo": "تراجع",
    "restriction_restored": "أعيدت الصلاحيات السابقة",
    "review_current_restrictions_required": "يلزم التحقق من القيود الحالية",
    "event": "حدث",
    "decision": "قرار",
    "correction": "تصحيح",
    "restriction": "تقييد",
    "model": "نموذج",
    "rule_decision": "قرار قاعدة",
    "mode": "وضع الحماية",
    "service_cleanup": "تنظيف إشعارات النظام",
    "execution": "نتائج التنفيذ",
    "knowledge": "المعرفة المكتسبة",
    "acquired": "معرفة مكتسبة",
    "reference": "معرفة معتمدة",
    "action_incomplete": "إجراء غير مكتمل",
    "checkpoint_failed": "تعذر تأكيد الحفظ المحلي",
    "source_changed_no_action": "يلزم التقاط الأصل مجددًا دون تخمين",
}


def human(value):
    return HUMAN_LABELS.get(value, "تحتاج مراجعة السجل الإداري")


def api_failure(exc):
    # Fixed diagnostic codes, never Telegram's potentially sensitive raw body.
    text = str(exc).lower()
    for fragment, code in (
        ("blocked by", "recipient_blocked_bot"),
        ("initiate conversation", "recipient_has_not_started_bot"),
        ("chat not found", "chat_not_found"),
        ("not enough rights", "insufficient_bot_rights"),
        ("administrator", "administrator_required"),
        ("timed out", "network_timeout"),
    ):
        if fragment in text:
            return code
    return type(exc).__name__


def normalize(text):
    text = (
        unicodedata.normalize("NFKC", (text or "")[:8192]).translate(TRANSLATE).lower()
    )
    text = "".join(
        c for c in text if unicodedata.category(c)[0] not in ("M", "C") and c != "ـ"
    )
    return " ".join(re.sub(r"[^\w\s]", " ", text).split())


@lru_cache(maxsize=256)
def compact(text):
    return normalize(text).replace(" ", "")


def contains(text, phrases):
    return any(compact(phrase) in text for phrase in phrases)


def indicators(text):
    text = compact(text)
    groups = {
        "income": (
            "دخل يومي",
            "مشروع دخل",
            "الاستثمار بالجوال",
            "الاستثمار من الجوال",
            "تبي فلوس",
            "تبي راتب",
            "دخل إضافي",
            "الدخل الإضافي",
            "وانت جالس ببيتك",
            "دخلت في مجال",
            "استثمار",
            "استثمر",
            "وظيفة من البيت",
        ),
        "promise": ("ارباح مضمونة", "ربح مضمون", "بدون مجهود", "ضاعف راس مالك"),
        "contact": (
            "تواصل خاص",
            "راسلني",
            "تواصل واتساب",
            "للتواصل",
            "احجز الان",
            "يكلمني",
            "كلمني",
            "تواصل معي",
            "التواصل الخاص",
        ),
        "research": ("الابحاث الطبية", "ابحاث طبية", "دراسات طبية", "تجارب سريرية"),
        "invitation": (
            "المشاركة",
            "شارك",
            "اللي يبغا",
            "اللي يبي",
            "مطلوب مشاركين",
            "نبحث عن مشاركين",
            "عروض",
        ),
        "medical": ("اجازات مرضية", "سكليفات", "سكليف", "اجازة مرضية"),
        "sale": ("للبيع", "للشراء", "بسعر", "اصدار", "معتمدة", "اطلب الان"),
        "sexual": ("افلام اباحية", "مقاطع اباحية", "سكس مباشر", "محتوى اباحي"),
        "deception": ("ادخل بيانات بطاقتك", "ارسل رمز التحقق", "فزت بجائزة"),
        "warning": (
            "احذر",
            "احذروا",
            "تحذير",
            "نصاب",
            "احتيال",
            "رسالة احتيالية",
            "لا تتواصل",
            "لا ترسل",
        ),
        "cars": (
            "سيارة",
            "سيارات",
            "قطع غيار",
            "صيانة",
            "اقساط",
            "تمويل",
            "تأمين",
            "ورشة",
            "مكينة",
            "قير",
            "زيت",
            "فرامل",
        ),
    }
    return {name for name, phrases in groups.items() if contains(text, phrases)}


def content(message):
    text = (getattr(message, "text", None) or getattr(message, "caption", None) or "")[
        :8192
    ]
    attachments = []
    for kind in (
        "photo",
        "video",
        "document",
        "audio",
        "voice",
        "sticker",
        "animation",
        "video_note",
    ):
        item = getattr(message, kind, None)
        if isinstance(item, (list, tuple)):
            item = item[-1] if item else None
        unique = getattr(item, "file_unique_id", None)
        if unique:
            attachments.append(f"{kind}:{unique}")
    normalized = compact(text)
    fingerprint = hashlib.sha256(
        (normalized + "|" + "|".join(attachments)).encode()
    ).hexdigest()
    links = sorted(set(re.findall(r"https?://[^\s<>]+|@[A-Za-z0-9_]{3,}", text, re.I)))
    for entity in tuple(getattr(message, "entities", None) or ()) + tuple(
        getattr(message, "caption_entities", None) or ()
    ):
        if getattr(entity, "url", None):
            links.append(entity.url)
    links = sorted(set(links))
    proof = hashlib.sha256(json_bytes([text, attachments, links])).hexdigest()
    exact = hashlib.sha256(json_bytes([normalized, attachments, links])).hexdigest()
    # Attachments are fingerprints only, not a claim to inspect their contents.
    return {
        "text": text,
        "normalized": normalized,
        "attachments": attachments,
        "fingerprint": fingerprint,
        "terms": sorted(set(normalize(text).split()))[:128],
        "links": links,
        "source_fingerprint": proof,
        "exact_fingerprint": exact,
    }


def json_bytes(value):
    import json

    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()


@dataclass(frozen=True)
class Verdict:
    level: str
    reason: str = ""
    model: str = ""


def classify(sample, models, chat_id, repeated=False, knowledge=None):
    knowledge = knowledge or {}
    profile = adaptive.features(sample["text"])
    entries = knowledge.get("entries", {})
    positive = adaptive.positive_match(sample, profile, entries)
    if profile["protected"]:
        return Verdict("safe", "protective discussion context")
    flags = indicators(sample["text"])
    advertising = "cars" not in flags and (
        ("income" in flags and ("contact" in flags or bool(sample.get("links"))))
        or ("medical" in flags and bool({"sale", "contact"} & flags))
        or ("research" in flags and bool({"invitation", "contact", "sale"} & flags))
    )
    corroborated = (
        {"income", "promise", "contact"} <= flags
        or {"medical", "sale", "contact"} <= flags
        or {"sexual", "contact"} <= flags
        or {"deception", "contact"} <= flags
    )
    model_match = False
    words = set(sample.get("terms") or normalize(sample["text"]).split())
    for key, model in list(models.items())[:MAX_MODELS]:
        learned = model.get("exact_chats", {}).get(str(chat_id), {})
        if (
            model.get("enabled")
            and not model.get("blocked_learning")
            and learned.get("enabled")
            and model.get("exact_fingerprint") == sample.get("exact_fingerprint")
            and model.get("exact_fingerprint") is not None
        ):
            substantial_exact = bool(sample["attachments"]) or (
                len(sample["normalized"]) >= 32
                and len(normalize(sample["text"]).split()) >= 6
            )
            if (
                substantial_exact
                and "cars" not in flags
                and (profile["categories"] or corroborated)
            ):
                return Verdict(
                    "suspect" if positive else "confirmed",
                    "moderator-learned exact fingerprint",
                    key,
                )
        shared = model.get("scope") == "global" and model.get("status") == "approved"
        if not model.get("enabled") or (
            not shared and str(chat_id) != str(model.get("chat_id"))
        ):
            continue
        # An approved example is not a bag of prohibited independent words.
        exact = (
            bool(model.get("normalized"))
            and sample["normalized"] == model["normalized"]
        )
        media = (
            bool(model.get("attachments"))
            and model["attachments"] == sample["attachments"]
        )
        substantial = (
            len(model.get("normalized", "")) >= 32
            and len(normalize(model.get("text", "")).split()) >= 6
        )
        identical_links = model.get("links", []) == sample.get("links", [])
        if (
            exact
            and identical_links
            and substantial
            and corroborated
            and "cars" not in flags
        ):
            if not model.get("attachments") or media:
                return Verdict(
                    "suspect" if positive else "confirmed",
                    "approved exact example + independent context",
                    key,
                )
        if exact or media:
            model_match = True
        # Bounded token overlap is a REVIEW signal only, never a confidence score
        # or a basis for deletion. Do not expand examples into independent words.
        expected = set(model.get("terms", []))
        if (
            len(words & expected) >= 6
            and len(words & expected) * 5 >= len(words | expected) * 4
        ):
            model_match = True
    signal_flags = flags - {"warning", "cars", "contact", "sale"}
    categories = [
        category
        for category in profile["categories"]
        if knowledge.get("reference_enabled", {}).get(category, True)
    ]
    acquired = (
        adaptive.learned_review(profile, entries) if not profile["protected"] else ""
    )
    if positive:
        return Verdict("safe", "accepted exact weak context; no new danger")
    if categories or acquired:
        return Verdict("suspect", categories[0] if categories else acquired)
    if (
        advertising
        or model_match
        or corroborated
        or (len(signal_flags) >= 2)
        or (repeated and signal_flags)
    ):
        return Verdict("suspect", "combined indicators; private review only")
    return Verdict("safe")


class GroupProtection:
    label = staticmethod(human)

    def __init__(self, host):
        self.h = host
        self.armed = set()  # ENFORCE never automatically resumes after restart.
        self.generation = 0
        self.queue = asyncio.Queue(maxsize=128)
        self.worker = None
        self.seen = OrderedDict()
        self.fingerprints = OrderedDict()
        self.pending = {}  # Per-admin short-lived confirmations; never persisted.
        self.lock = asyncio.Lock()
        self.next_api_at = 0.0
        self.notice_next_at = 0.0
        self.sources = OrderedDict()  # Routing metadata only, no normal chat text.
        self.decision_locks = {}
        self.review_dirty = set()
        self.review_worker = None
        self.measurements = adaptive.Measurements()
        self.arrivals = OrderedDict()
        self.fragments = OrderedDict()
        self.notice_limit = asyncio.Semaphore(3)
        self.notice_group_locks = {}
        self.recipient_locks = {}
        self.recipient_next = {}
        self.pending_remote = {}
        self.remote_confirmed = set()
        self.sender_work = {}
        self.service_queue = asyncio.Queue(maxsize=128)
        self.service_worker = None
        self.service_seen = OrderedDict()
        self.service_next_at = 0.0

    def state(self):
        value = self.h["global_settings"].get("group_protection")
        if not isinstance(value, dict) or value.get("schema") != 1:
            return None
        if any(
            not isinstance(value.get(k), dict)
            for k in ("groups", "models", "restrictions")
        ) or not isinstance(value.get("events"), list):
            return None
        if type(value.get("enabled")) is not bool:
            return None
        if "incidents" in value and not isinstance(value["incidents"], dict):
            return None
        if "message_incidents" in value and (
            not isinstance(value["message_incidents"], dict)
            or any(
                not isinstance(k, str) or not isinstance(v, str)
                for k, v in value["message_incidents"].items()
            )
        ):
            return None
        if "knowledge" in value and (
            not isinstance(value["knowledge"], dict)
            or value["knowledge"].get("schema") != 1
            or not isinstance(value["knowledge"].get("entries"), dict)
        ):
            return None
        if len(value["models"]) > MAX_MODELS:
            return None
        knowledge = value.get("knowledge")
        if knowledge is not None:
            if (
                type(knowledge.get("revision")) is not int
                or len(knowledge["entries"]) > 1000
                or not isinstance(knowledge.get("history"), list)
                or not isinstance(knowledge.get("reference_enabled"), dict)
            ):
                return None
            for entry in knowledge["entries"].values():
                if (
                    not isinstance(entry, dict)
                    or type(entry.get("enabled")) is not bool
                    or entry.get("polarity") not in ("safe", "violation")
                    or entry.get("level")
                    not in ("reference", "acquired", "pending", "disabled")
                    or not isinstance(entry.get("profile"), dict)
                    or any(
                        not isinstance(entry["profile"].get(key), list)
                        for key in ("signals", "tokens", "categories")
                    )
                ):
                    return None
        for group in value["groups"].values():
            if (
                not isinstance(group, dict)
                or group.get("mode") not in ("OFF", "MONITOR", "ENFORCE")
                or type(group.get("monitor_reviewed", False)) is not bool
            ):
                return None
        for model in value["models"].values():
            if not isinstance(model, dict) or type(model.get("enabled")) is not bool:
                return None
            if (
                not isinstance(model.get("text"), str)
                or not isinstance(model.get("normalized"), str)
                or not isinstance(model.get("attachments"), list)
            ):
                return None
        return value

    def initialized(self):
        state = self.state()
        if state is None:
            existing = self.h["global_settings"].get("group_protection")
            if existing is not None:
                raise ValueError(
                    "Corrupt protection settings; OFF; restore/review the checkpoint"
                )
            state = {
                "schema": 1,
                "enabled": False,
                "groups": {},
                "models": {},
                "restrictions": {},
                "events": [],
            }
            self.h["global_settings"]["group_protection"] = state
        return state

    def mode(self, cid):
        state = self.state()
        if state is None or not state["enabled"]:
            return "OFF"
        group = state["groups"].get(str(cid))
        mode = group.get("mode", "OFF") if isinstance(group, dict) else "OFF"
        if mode not in ("MONITOR", "ENFORCE"):
            return "OFF"
        if mode == "ENFORCE" and cid not in self.armed:
            return "OFF"
        return mode

    def mode_label(self, cid):
        return MODE_LABELS[self.mode(cid)]

    def knowledge(self, *, create=False):
        state = self.state()
        if state is None:
            return {"schema": 1, "entries": {}}
        existing = state.get("knowledge")
        if existing is not None:
            return existing
        data = {
            "schema": 1,
            "reference_version": adaptive.VERSION,
            "reference": {
                name: list(phrases) for name, phrases in adaptive.REFERENCE.items()
            },
            "reference_enabled": {key: True for key in adaptive.CATEGORIES},
            "entries": {},
            "revision": 1,
            "history": [],
        }
        if create:
            state["knowledge"] = data
        return data

    def learn_context(self, incident, decision, actor):
        if self.mode(incident["chat_id"]) == "OFF":
            return False
        sample = self.incident_sample(incident)
        if not sample or not sample.get("text") and not sample.get("attachments"):
            return False
        store = self.knowledge(create=True)
        key = adaptive.profile_key(sample, decision)
        entries = store["entries"]
        if key not in entries:
            today = int(time.time() // 86400)
            issued = sum(
                entry.get("actor_id") == actor
                and int(entry.get("at", 0) // 86400) == today
                for entry in entries.values()
            )
            if len(entries) >= 1000 or issued >= 20:
                return False
            analysis_text = "\n".join(sample.get("context", [])) or sample.get(
                "text", ""
            )
            profile = adaptive.features(analysis_text)
            categories = profile["categories"]
            entries[key] = {
                "id": key,
                "fingerprint": sample["exact_fingerprint"],
                "polarity": decision,
                "profile": profile,
                "category": categories[0] if categories else "",
                "enabled": True,
                "level": "acquired" if len(profile["signals"]) >= 2 else "pending",
                "actor_id": actor,
                "actor_name": self.actor_name(actor),
                "chat_id": incident["chat_id"],
                "at": time.time(),
                "source_incident": incident["id"],
                "model": incident.get("model"),
                "history": [],
            }
            store["revision"] += 1
        incident["knowledge_id"] = key
        return entries[key].get("enabled") is True

    def execution_enabled(self, incident, generation):
        cid = incident["chat_id"]
        return bool(
            generation == self.generation
            and not self.h["_release_locked"]()
            and not incident.get("cancelled")
            and self.mode(cid) != "OFF"
            and (self.mode(cid) == "ENFORCE" or incident.get("manual_authorized"))
        )

    def received_update(self, update, started):
        message, chat = (
            getattr(update, "effective_message", None),
            getattr(update, "effective_chat", None),
        )
        if message and chat and chat.type in ("group", "supergroup"):
            self.arrivals[chat.id, message.message_id] = {
                "started": started,
                "queued": time.perf_counter(),
            }
            self.measurements.add("webhook", (time.perf_counter() - started) * 1000)
            while len(self.arrivals) > 2048:
                self.arrivals.popitem(last=False)

    def track_remote(self, incident):
        meta = self.h.get("_STATE_META", {})
        self.pending_remote[incident["id"]] = (
            meta.get("lineage"),
            meta.get("revision", 0),
        )
        self.remote_confirmed.discard(incident["id"])

    def checkpoint_ack(self, bot, lineage, revision):
        for iid, required in list(self.pending_remote.items()):
            if required[0] == lineage and required[1] <= revision:
                self.pending_remote.pop(iid, None)
                self.remote_confirmed.add(iid)
                incident = (self.state() or {}).get("incidents", {}).get(iid)
                if incident:
                    self.queue_review_refresh(bot, incident)

    async def private_request(self, bot, uid, method, **kwargs):
        lock = self.recipient_locks.setdefault(uid, asyncio.Lock())
        async with lock:
            for attempt in range(2):
                await asyncio.sleep(
                    max(
                        0,
                        self.recipient_next.get(uid, 0) - time.monotonic(),
                        self.notice_next_at - time.monotonic(),
                    )
                )
                async with self.notice_limit:
                    await asyncio.sleep(max(0, self.notice_next_at - time.monotonic()))
                    started = time.perf_counter()
                    try:
                        result = await method(chat_id=uid, **kwargs)
                        self.recipient_next[uid] = time.monotonic() + 1.1
                        return result
                    except self.h["RetryAfter"] as exc:
                        delay = exc.retry_after
                        delay = (
                            delay.total_seconds()
                            if hasattr(delay, "total_seconds")
                            else float(delay)
                        )
                        self.notice_next_at = time.monotonic() + max(delay, 1.1)
                        if attempt:
                            raise
                    finally:
                        self.measurements.add(
                            "telegram_private_api",
                            (time.perf_counter() - started) * 1000,
                        )

    def group_title(self, cid):
        return self.h["known_chats"].get(cid, {}).get("title") or "المجموعة المعنية"

    @staticmethod
    def saudi_time(stamp):
        if not isinstance(stamp, (int, float)):
            return "الوقت غير متاح"
        return (
            time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(stamp + 10800))
            + " بتوقيت السعودية"
        )

    def actor_name(self, uid):
        if not uid:
            return "النظام الآلي"
        for members in self.h["known_chats_admins"].values():
            name = members.get(uid, members.get(str(uid)))
            if isinstance(name, str) and name.strip():
                return name[:80]
        return "المشرف المخول"

    def remember_actor(self, actor, cid=None):
        name = getattr(actor, "full_name", None) or getattr(actor, "first_name", None)
        if name and cid is not None:
            self.h["known_chats_admins"].setdefault(cid, {})[actor.id] = str(name)[:80]

    def trace(self, stage, cid, mid=0, **fields):
        # Only fixed operational labels/IDs; never samples, URLs or private text.
        self.h["logger"].info(
            "protection_%s chat=%s mid=%s mode=%s %s",
            stage,
            cid,
            mid,
            self.mode(cid),
            " ".join(f"{key}={value}" for key, value in fields.items()),
        )

    def cleanup_enabled(self, cid):
        state = self.state()
        group = state.get("groups", {}).get(str(cid), {}) if state else {}
        return group.get("service_cleanup") is True

    @staticmethod
    def service_message(message):
        # Whitelist official fields: never inspect text, captions, or the
        # nested pinned_message's ID. Creation notices cannot be deleted.
        fields = (
            "new_chat_members",
            "left_chat_member",
            "new_chat_title",
            "new_chat_photo",
            "delete_chat_photo",
            "pinned_message",
            "message_auto_delete_timer_changed",
            "video_chat_scheduled",
            "video_chat_started",
            "video_chat_ended",
            "video_chat_participants_invited",
            "forum_topic_edited",
            "forum_topic_closed",
            "forum_topic_reopened",
            "general_forum_topic_hidden",
            "general_forum_topic_unhidden",
            "write_access_allowed",
            "chat_background_set",
        )
        return any(getattr(message, key, None) for key in fields)

    async def service_intake(self, update, context):
        message, chat = update.effective_message, update.effective_chat
        if (
            not message
            or not chat
            or chat.type not in ("group", "supergroup")
            or not self.cleanup_enabled(chat.id)
            or self.h["_release_locked"]()
            or not self.service_message(message)
        ):
            return
        key = (chat.id, message.message_id)
        if key in self.service_seen:
            return
        try:
            self.service_queue.put_nowait(key)
        except asyncio.QueueFull:
            return  # Housekeeping fails open without delaying voting/publishing.
        self.service_seen[key] = True
        while len(self.service_seen) > 2048:
            self.service_seen.popitem(last=False)
        if self.service_worker is None or self.service_worker.done():
            self.service_worker = self.h["_background_task"](
                self.drain_services(context.bot), service=True
            )

    async def drain_services(self, bot):
        RetryAfter = self.h["RetryAfter"]
        while not self.service_queue.empty():
            cid, mid = self.service_queue.get_nowait()
            try:
                for attempt in range(2):
                    delay = self.service_next_at - time.monotonic()
                    if delay > 0:
                        await asyncio.sleep(delay)
                    if not self.cleanup_enabled(cid) or self.h["_release_locked"]():
                        break  # Recheck after waiting; OFF switch cancels queued work.
                    try:
                        await bot.delete_message(chat_id=cid, message_id=mid)
                        break
                    except RetryAfter as exc:
                        delay = exc.retry_after
                        delay = (
                            delay.total_seconds()
                            if hasattr(delay, "total_seconds")
                            else float(delay)
                        )
                        self.service_next_at = time.monotonic() + max(1.1, delay)
                        if attempt or delay > 30:
                            break
                    except Exception:
                        break  # Timeout/permissions failure never retries blindly.
                    finally:
                        self.service_next_at = max(
                            self.service_next_at, time.monotonic() + 1.1
                        )
            finally:
                self.service_queue.task_done()

    async def central(self, bot, uid):
        return await self.h["_can_use_admin_panel"](bot, uid)

    async def authorized(self, bot, uid, cid=None, *, group_only=False):
        if not group_only and self.h["_is_bot_owner"](uid):
            return True
        if cid is None or cid not in self.h["known_chats"]:
            return False
        try:
            member = await bot.get_chat_member(cid, uid)
            return member.status in ("creator", "administrator") and not getattr(
                getattr(member, "user", None), "is_bot", False
            )
        except Exception as exc:
            if group_only:
                self.trace(
                    "review_permission",
                    cid,
                    recipient=uid,
                    result="lookup_failed",
                    error=api_failure(exc),
                )
            return False

    async def persist(self, bot, *, wait_remote=True):
        if not self.h["save_state"](sync=True):
            self.h["logger"].warning("protection_checkpoint result=local_failed")
            return False
        if not wait_remote:
            self.h["_request_remote_checkpoint"]()
            return True  # Local journal only; never label this a remote commit.
        ok = await self.h["_confirm_remote_state"](bot)
        self.h["logger"].info(
            "protection_checkpoint result=%s",
            "confirmed" if ok else "remote_unconfirmed",
        )
        return ok

    @staticmethod
    def incident_id(cid, mid):
        return hashlib.sha256(f"{cid}:{mid}".encode()).hexdigest()[:20]

    @staticmethod
    def stamp(value):
        return int(value.timestamp()) if hasattr(value, "timestamp") else None

    def remember_source(self, message, cid, user, sender, sample):
        date = self.stamp(getattr(message, "date", None))
        if date is None:
            return
        key = f"{cid}:{message.message_id}"
        self.sources[key] = {
            "chat_id": cid,
            "message_id": message.message_id,
            "user_id": user.id if user and not sender else 0,
            "sender_chat_id": sender.id if sender else None,
            "sender_kind": "channel"
            if sender
            else ("bot" if getattr(user, "is_bot", False) else "user"),
            "date": date,
            "proof": sample["source_fingerprint"],
            "seen_at": time.time(),
            "generation": self.generation,
            "sender_name": str(
                getattr(sender, "title", None)
                or getattr(user, "full_name", None)
                or getattr(user, "first_name", None)
                or "اسم المرسل غير متاح"
            )[:128],
        }
        self.sources.move_to_end(key)
        while len(self.sources) > 2000:
            self.sources.popitem(last=False)

    def resolve_forward(self, message, sample):
        if not sample.get("text") and not sample.get("attachments"):
            return None
        origin = getattr(message, "forward_origin", None)
        kind = getattr(origin, "type", None)
        date = self.stamp(getattr(origin, "date", None))
        if kind not in ("user", "channel", "chat") or date is None:
            return None
        candidates = dict(self.sources)
        state = self.state()
        for request in state.get("incidents", {}).values() if state else []:
            source = request.get("source")
            if source:
                saved = dict(source)
                saved["closed_incident"] = bool(request.get("decision"))
                candidates.setdefault(
                    f"{source['chat_id']}:{source['message_id']}", saved
                )
        matches = []
        for source in candidates.values():
            if source.get("generation") != self.generation and not source.get(
                "closed_incident"
            ):
                continue
            if (
                source.get("proof") != sample["source_fingerprint"]
                or source.get("date") != date
            ):
                continue
            if time.time() - source.get("seen_at", 0) > 172800:
                continue
            if kind == "user":
                user = getattr(origin, "sender_user", None)
                if (
                    not user
                    or source["user_id"] != user.id
                    or source.get("sender_chat_id")
                ):
                    continue
            elif kind == "channel":
                chat = getattr(origin, "chat", None)
                if (
                    not chat
                    or source["chat_id"] != chat.id
                    or source["message_id"] != getattr(origin, "message_id", None)
                ):
                    continue
            else:
                sender = getattr(origin, "sender_chat", None)
                if not sender or source.get("sender_chat_id") != sender.id:
                    continue
            matches.append(source)
        # Never select a newest/nearest/first candidate or use display names.
        return matches[0] if len(matches) == 1 else None

    def incident(self, cid, uid, mid, sample, *, kind, source=None):
        state = self.initialized()
        records = state.setdefault("incidents", {})
        base = self.incident_id(cid, mid)
        iid = state.get("message_incidents", {}).get(base, base)
        current = records.get(iid)
        proof = sample.get("source_fingerprint", sample["fingerprint"])
        if current and current.get("decision"):
            if current["proof"] == proof:
                return current
            # A closed decision is immutable. An actual edit gets its own
            # content revision; old cards and learned provenance keep their ID.
            iid = hashlib.sha256(f"{base}:{proof}".encode()).hexdigest()[:20]
            state.setdefault("message_incidents", {})[base] = iid
            current = records.get(iid)
            if current and current.get("decision"):
                return current
        source = source or self.sources.get(f"{cid}:{mid}")
        if not current:
            current = {
                "id": iid,
                "chat_id": cid,
                "user_id": uid,
                "message_id": mid,
                "at": time.time(),
                "decision": None,
                "status": "pending_review",
                "notices": {},
            }
            records[iid] = current
        current.update(
            proof=proof,
            sample=copy.deepcopy(sample),
            source=copy.deepcopy(source),
            sender_name=(source or {}).get("sender_name")
            or current.get("sender_name", "اسم المرسل غير متاح"),
            sender_kind=sample.get(
                "sender_kind", (source or {}).get("sender_kind", "user")
            ),
        )
        # A forward changes delivery metadata, never the original sender identity.
        if source:
            current["sender_kind"] = source["sender_kind"]
        current["kind"] = kind
        self.compact_samples()
        return current

    def learn_exact(self, sample, cid, actor):
        if self.mode(cid) == "OFF":
            return None
        if not sample.get("text") and not sample.get("attachments"):
            return None
        state = self.initialized()
        exact = sample.get("exact_fingerprint")
        if not exact:
            return None
        key = next(
            (
                key
                for key, model in state["models"].items()
                if model.get("exact_fingerprint") == exact
                or (
                    model.get("fingerprint") == sample["fingerprint"]
                    and model.get("links", []) == sample.get("links", [])
                )
            ),
            exact[:20],
        )
        model = state["models"].get(key)
        if model is None:
            if len(state["models"]) >= MAX_MODELS:
                return None
            model = {
                **copy.deepcopy(sample),
                "chat_id": 0,
                "scope": "exact",
                "status": "learned_exact",
                "enabled": True,
                "approved_by": None,
                "reported_by": actor,
                "history": [],
                "submissions": [],
            }
            state["models"][key] = model
        if not model.get("blocked_learning"):
            model.setdefault("exact_chats", {}).setdefault(
                str(cid),
                {
                    "enabled": True,
                    "actor_id": actor,
                    "at": time.time(),
                },
            )
        reports = model.setdefault("submissions", [])
        if not any(
            r.get("chat_id") == cid and r.get("reported_by") == actor for r in reports
        ):
            reports.append(
                {
                    "chat_id": cid,
                    "reported_by": actor,
                    "at": time.time(),
                    "kind": "exact_learning",
                }
            )
        return key

    def compact_samples(self):
        records = self.state().get("incidents", {})
        for request in records.values():
            if request.get("decision") == "violation" and request.get("model"):
                request["sample_ref"] = request["model"]
                request.pop("sample", None)
        bodies = [request for request in records.values() if request.get("sample")]
        for request in bodies[:-300]:
            request.pop("sample", None)
            request["sample_expired"] = True

    def incident_sample(self, incident):
        sample = incident.get("sample") or self.state()["models"].get(
            incident.get("sample_ref")
        )
        if not sample:
            return None
        sample = copy.deepcopy(sample)
        sample["source_fingerprint"] = incident["proof"]
        return sample

    async def decide(self, bot, incident, decision, actor, *, verdict=None):
        started = time.perf_counter()
        iid, cid = incident["id"], incident["chat_id"]
        expected_proof = incident["proof"]
        lock = self.decision_locks.setdefault(iid, asyncio.Lock())
        if lock.locked() or incident.get("decision") or self.mode(cid) == "OFF":
            return False
        async with lock:
            if (
                incident.get("decision")
                or self.h["_release_locked"]()
                or self.mode(cid) == "OFF"
            ):
                return False
            if (
                actor
                and not await self.authorized(bot, actor, cid, group_only=True)
                and not (
                    incident.get("central_actor") and await self.central(bot, actor)
                )
            ):
                return False
            if (
                incident.get("decision")
                or self.mode(cid) == "OFF"
                or incident["proof"] != expected_proof
            ):
                return False
            sample = self.incident_sample(incident)
            if decision == "violation" and not sample:
                incident["status"] = "source_capture_required"
                return False
            if decision == "violation" and incident.get("user_id"):
                target = await bot.get_chat_member(cid, incident["user_id"])
                if target.status not in ("member", "restricted") or self.h[
                    "_is_bot_owner"
                ](incident["user_id"]):
                    incident["status"] = "protected_account_no_action"
                    return False
            if (
                incident.get("decision")
                or self.mode(cid) == "OFF"
                or incident["proof"] != expected_proof
            ):
                return False
            current = self.sources.get(f"{cid}:{incident['message_id']}")
            if current and current["proof"] == incident["proof"]:
                incident["source"] = copy.deepcopy(current)
            incident.update(
                decision=decision,
                actor_id=actor,
                decided_at=time.time(),
                status="processing",
                claim_generation=self.generation,
                mode_at_decision=self.mode(cid),
                manual_authorized=bool(actor),
                actor_name=self.actor_name(actor),
            )
            results = incident.setdefault("results", {})
            for name in ("delete", "restrict", "command", "knowledge"):
                results.setdefault(name, None)
            if not await self.persist(bot, wait_remote=False):
                incident["status"] = "decision_checkpoint_failed_no_action"
                return True
            if not self.execution_enabled(incident, incident["claim_generation"]):
                incident["status"] = "cancelled_no_action"
            elif decision == "safe":
                results["knowledge"] = (
                    self.learn_context(incident, "safe", actor) if sample else False
                )
                incident["status"] = "safe_no_action"
            else:
                incident["model"] = (
                    verdict.model if verdict else self.learn_exact(sample, cid, actor)
                )
                learned = (
                    self.learn_context(incident, "violation", actor)
                    if actor
                    else bool(incident["model"])
                )
                results["knowledge"] = bool(learned)
                if not incident["model"]:
                    incident["status"] = "model_capacity_no_action"
                elif not await self.persist(bot, wait_remote=False):
                    results["knowledge"] = False
                    incident["status"] = "learning_checkpoint_failed_no_action"
                elif self.mode(cid) == "MONITOR" and not actor:
                    incident["status"] = "monitor_no_action"
                else:
                    await self.enforce_incident(
                        bot,
                        incident,
                        verdict
                        or Verdict(
                            "confirmed",
                            "authorized moderator report",
                            incident["model"],
                        ),
                        incident["claim_generation"],
                    )
            self.event(
                cid,
                incident["user_id"],
                incident["message_id"],
                Verdict(
                    "safe" if decision == "safe" else "confirmed",
                    "authorized decision",
                    incident.get("model") or "",
                ),
                incident["status"],
                notify=not actor
                and decision == "violation"
                and incident["status"] != "restricted_deleted",
            )
            self.compact_samples()
            committed = await self.persist(bot, wait_remote=False)
            if not committed:
                results["knowledge"] = False
                incident["status"] = "checkpoint_failed"
                self.pending_remote.pop(iid, None)
                self.remote_confirmed.discard(iid)
            else:
                self.track_remote(incident)
            self.measurements.add(
                "manual_decision" if actor else "automatic_execution",
                (time.perf_counter() - started) * 1000,
            )
            self.trace(
                "decision",
                cid,
                incident["message_id"],
                actor=actor,
                decision=decision,
                status=incident["status"],
            )
            self.queue_review_refresh(bot, incident)
            return True

    def outcome(self, incident, fresh=True):
        prefix = "" if fresh else "عولج الطلب مسبقاً أو يجري تنفيذه؛ لن يُكرر. "
        status = incident.get("status", "pending")
        descriptions = {
            "restricted_deleted": "تم تأكيد حذف الأصل وتقييد الإرسال دون طرد.",
            "deleted_existing_restriction": "تأكد حذف الأصل؛ أبقي القيد السابق دون إعادة فرضه.",
            "source_capture_required": "لم يتخذ قرار؛ المحتوى غير متاح. رد على الأصل بـ /x عند الحاجة.",
            "restricted_delete_unconfirmed": "تأكد التقييد؛ لم يتأكد حذف الأصل.",
            "safe_no_action": "اعتمدت الرسالة سليمة؛ لا إجراء عقابي.",
            "off_no_action": "الحماية متوقفة؛ لم ينفذ إجراء أو تعلم جديد.",
            "monitor_no_action": "تم تسجيل مخالفة وحفظ التعلم منها؛ الحالة: المراقبة فقط. لم يتم حذف الرسالة أو تقييد العضو.",
        }
        corrections = incident.get("corrections", [])
        corrected = (
            f" · تصحيح إداري: {human(incident.get('corrected_decision'))} بواسطة {self.actor_name(corrections[-1]['actor_id'])} · {human(incident.get('correction_status'))}"
            if corrections
            else ""
        )
        results = incident.get("results", {})
        details = []
        for name, label in (
            ("delete", "حذف الأصل"),
            ("command", "حذف رد المشرف"),
            ("restrict", "تقييد الإرسال"),
            ("knowledge", "تسجيل المعرفة محليًا"),
        ):
            if name == "command" and not incident.get("command_message_id"):
                continue
            if name in results:
                details.append(
                    label
                    + (": تأكد" if results[name] is True else ": لم ينفذ أو لم يتأكد")
                )
        return (
            f"{prefix}🛡️ نتيجة البلاغ\nالمجموعة: {self.group_title(incident.get('chat_id'))}\nالقرار: {human(incident.get('decision', 'pending'))} · المشرف: {self.actor_name(incident.get('actor_id'))}\n"
            + descriptions.get(status, f"لم يُؤكد اكتمال الإجراء؛ {human(status)}.")
            + corrected
            + ("\n" + "\n".join(details) if details else "")
        )

    def review_message(self, ids):
        state = self.state() or {}
        requests = [state.get("incidents", {}).get(iid) for iid in ids]
        requests = [request for request in requests if request]
        if len(requests) != 1:
            return "بطاقة سابقة؛ راجع سجل المجموعة الخاص للاطلاع على القرارات.", None
        request = requests[0]
        iid, cid = request["id"], request["chat_id"]
        group = html.escape(self.group_title(cid))
        token = request["proof"][:10]
        divider = "━━━━━━━━━━━━━━"
        if request.get("decision"):
            actor = html.escape(
                request.get("actor_name") or self.actor_name(request.get("actor_id"))
            )
            results = request.get("results", {})
            if not results and request.get("status") == "restricted_deleted":
                results = {"delete": True, "restrict": True}
            if request["decision"] == "safe":
                lines = [
                    "<b>🛡️ تمت مراجعة الرسالة</b>",
                    divider,
                    f"المجموعة: {group}",
                    "القرار: رسالة سليمة",
                    f"تمت المراجعة بواسطة: {actor}",
                    "✅ تم تسجيل المعرفة الإيجابية"
                    if results.get("knowledge")
                    else "⚠️ لم يتأكد تسجيل المعرفة الإيجابية",
                    "لم يتخذ أي إجراء بحق العضو.",
                ]
                thanks = f"شكرا لك يا {actor} على مساهمتك في تحسين نظام الحماية."
            else:
                full = (
                    not request.get("command_message_id")
                    or results.get("command") is True
                ) and all(
                    results.get(key) is True
                    for key in ("delete", "restrict", "knowledge")
                )
                lines = [
                    "<b>🛡️ تمت معالجة المخالفة</b>"
                    if full
                    else "<b>🛡️ نتيجة المعالجة | إجراء غير مكتمل</b>",
                    divider,
                    f"المجموعة: {group}",
                    f"تمت المعالجة بواسطة: {actor}",
                ]
                labels = {
                    "delete": "حذف الرسالة المخالفة",
                    "restrict": "تقييد العضو عن الإرسال",
                    "knowledge": "تسجيل المعرفة المكتسبة",
                }
                if request.get("command_message_id"):
                    labels["command"] = "حذف رد المشرف بالكامل"
                for key, label in labels.items():
                    value = results.get(key)
                    lines.append(("✅ تم " if value is True else "⚠️ لم يتأكد ") + label)
                if not full:
                    lines.append(
                        "راجع السجل وصلاحيات البوت؛ لا تفترض اكتمال الإجراء عند تعذر الاتصال."
                    )
                thanks = f"شكرا لك يا {actor} على مساهمتك في حماية المجموعة."
            lines.extend(
                [
                    f"وقت المعالجة: {self.saudi_time(request.get('executed_at') or request.get('decided_at'))}"
                ]
            )
            if iid in self.remote_confirmed:
                lines.append("تأكد حفظ الحالة في النسخ الخاصة.")
            else:
                lines.append(
                    "التسجيل المحلي لا يعني تأكيد الحفظ البعيد؛ تحقق من سجل النسخ الخاصة."
                )
            lines.extend([divider, thanks])
            return "\n".join(lines), self.markup(
                [[("✓ حسنا", f"protect:ack:{iid}:{token}")]]
            )
        sample = self.incident_sample(request) or {}

        def safe_body(value, limit):
            value = re.sub(
                r"(?:https?://|www\.|(?:t\.me|telegram\.me)/)[^\s<>]+",
                "[رابط في الأصل]",
                value,
                flags=re.I,
            )
            value = value.replace("@", "＠")
            return html.escape(value[:limit]) + ("…" if len(value) > limit else "")

        body = sample.get("text") or (
            "مرفق أو وسائط؛ لم يفحص محتواها الداخلي."
            if sample.get("attachments")
            else "المحتوى غير متاح؛ لا تخمين أو عقوبة."
        )
        category = adaptive.CATEGORIES.get(
            request.get("category"), "رسالة مشتبه بها تحتاج مراجعة"
        )
        reason = "ترابط مؤشرات السياق يستدعي مراجعة بشرية، ولا يمثل حكمًا مؤكدًا."
        if request.get("review_reason") == "fragmented_sender_context":
            reason = "مؤشرات متكاملة في رسائل متتابعة من المرسل نفسه داخل هذه المجموعة."
        lines = [
            "<b>🛡️ تنبيه أمني | مراجعة مطلوبة</b>",
            divider,
            f"المجموعة: {group}",
            f"المرسل: {html.escape(request.get('sender_name', 'الاسم غير متاح'))}",
            f"⚠️ نوع الاشتباه: {html.escape(category)}",
            f"الرسالة: <pre>{safe_body(body, 1000)}</pre>",
            f"سبب الاشتباه: {reason}",
        ]
        if sample.get("context"):
            lines.append(
                "سياق رسائله المتتابعة: <pre>"
                + safe_body(" | ".join(sample["context"]), 400)
                + "</pre>"
            )
        lines.extend(
            [
                f"وقت الرصد: {self.saudi_time(request.get('at'))}",
                f"وضع الحماية: {self.mode_label(cid)}",
                "الحالة: بانتظار قرار المشرف",
                divider,
                "لم يتخذ النظام أي إجراء بحق العضو حتى الآن.",
            ]
        )
        rows = [[("مشاهدة الرسالة الأصلية", f"protect:open:{iid}:{token}")]]
        if self.mode(cid) != "OFF":
            rows.append(
                [
                    ("اعتماد ومعالجة", f"protect:decision:{iid}:violation:{token}"),
                    ("رسالة سليمة", f"protect:decision:{iid}:safe:{token}"),
                ]
            )
        return "\n".join(lines), self.markup(rows)

    async def refresh_reviews(self, bot, incident):
        async def update(uid, record):
            try:
                if not await self.authorized(
                    bot, int(uid), incident["chat_id"], group_only=True
                ):
                    await bot.edit_message_reply_markup(
                        chat_id=int(uid),
                        message_id=record["message_id"],
                        reply_markup=None,
                    )
                    return

                async def edit(**kwargs):
                    if not await self.authorized(
                        bot, int(uid), incident["chat_id"], group_only=True
                    ):
                        return None
                    text, keyboard = self.review_message([incident["id"]])
                    return await bot.edit_message_text(
                        message_id=record["message_id"],
                        text=text,
                        reply_markup=keyboard,
                        disable_web_page_preview=True,
                        parse_mode="HTML",
                        **kwargs,
                    )

                await self.private_request(bot, int(uid), edit)
            except Exception as exc:
                self.trace(
                    "review_refresh",
                    incident["chat_id"],
                    result="failed",
                    error=api_failure(exc),
                )

        await asyncio.gather(
            *(
                update(uid, record)
                for uid, record in list(incident.get("notices", {}).items())
            )
        )

    def queue_review_refresh(self, bot, incident):
        if not incident.get("notices"):
            return
        self.review_dirty.add(incident["id"])
        if self.review_worker is None or self.review_worker.done():
            self.review_worker = self.h["_background_task"](
                self.drain_review_edits(bot), service=True
            )

    async def drain_review_edits(self, bot):
        while self.review_dirty:
            iid = self.review_dirty.pop()
            request = (
                self.state().get("incidents", {}).get(iid) if self.state() else None
            )
            if request:
                await self.refresh_reviews(bot, request)

    async def spam_command(self, update, context):
        started = time.perf_counter()
        actor, chat, message = (
            update.effective_user,
            update.effective_chat,
            update.effective_message,
        )
        if (
            not actor
            or not chat
            or chat.type not in ("group", "supergroup")
            or actor.id in self.h["sessions"]
        ):
            return
        if not await self.authorized(context.bot, actor.id, chat.id, group_only=True):
            return
        if self.mode(chat.id) == "OFF" or self.h["_release_locked"]():
            try:
                await context.bot.send_message(
                    chat_id=actor.id, text="الحماية متوقفة؛ لم ينفذ إجراء أو تعلم جديد."
                )
            except Exception:
                pass
            return
        target = getattr(message, "reply_to_message", None)
        if (
            not target
            or getattr(getattr(target, "chat", None), "id", chat.id) != chat.id
        ):
            return
        user, sender = (
            getattr(target, "from_user", None),
            getattr(target, "sender_chat", None),
        )
        if not user and not sender:
            return
        self.remember_actor(actor, chat.id)
        sample = content(target)
        self.remember_source(target, chat.id, user, sender, sample)
        source = self.sources.get(f"{chat.id}:{target.message_id}")
        if not source:
            return
        incident = self.incident(
            chat.id,
            source["user_id"],
            target.message_id,
            sample,
            kind="manual",
            source=source,
        )
        if not incident.get("decision"):
            incident["command_message_id"] = message.message_id
        fresh = await self.decide(context.bot, incident, "violation", actor.id)
        self.measurements.add("x_command", (time.perf_counter() - started) * 1000)
        if fresh and all(
            incident.get("results", {}).get(key) is True
            for key in ("delete", "restrict", "command", "knowledge")
        ):
            return  # Deliberately no group/private success message, button or timer.
        if not fresh and incident.get("decision"):
            return
        try:
            await context.bot.send_message(
                chat_id=actor.id,
                text=self.outcome(incident, fresh)
                + "\nراجع السجل وصلاحيات البوت؛ لا تعاود الإجراء عند نتيجة اتصال غير مؤكدة.",
            )
        except Exception:
            pass

    async def correct(self, query, bot, actor, iid, decision):
        if decision not in ("safe", "violation") or not await self.central(bot, actor):
            return
        parent = self.state().get("incidents", {}).get(iid) if self.state() else None
        if not parent or parent.get("corrected_decision") == decision:
            return
        lock = self.decision_locks.setdefault(iid, asyncio.Lock())
        if lock.locked():
            await query.message.reply_text("الطلب قيد التنفيذ؛ لا تصحيح متزامن.")
            return
        async with lock:
            if parent.get("corrected_decision") == decision:
                return
            parent["cancelled"] = True
            parent.setdefault("corrections", []).append(
                {"decision": decision, "actor_id": actor, "at": time.time()}
            )
            parent["corrected_decision"] = decision
            if decision == "safe":
                entry = (
                    self.knowledge().get("entries", {}).get(parent.get("knowledge_id"))
                )
                if entry:
                    entry.setdefault("history", []).append(
                        {
                            "before": {
                                "enabled": entry.get("enabled"),
                                "level": entry.get("level"),
                            },
                            "action": "correct",
                            "by": actor,
                            "actor_name": self.actor_name(actor),
                            "at": time.time(),
                        }
                    )
                    entry.update(enabled=False, level="disabled")
                    self.knowledge()["revision"] += 1
                self.generation += 1
                self.learn_context(parent, "safe", actor)
                model = self.state()["models"].get(parent.get("model"))
                if model:
                    model.update(
                        enabled=False, blocked_learning=True, status="disabled"
                    )
                await self.persist(bot)
                record = self.state()["restrictions"].get(
                    f"{parent['chat_id']}:{parent['user_id']}"
                )
                others = [
                    r
                    for r in self.state().get("incidents", {}).values()
                    if r["id"] != iid
                    and r["chat_id"] == parent["chat_id"]
                    and r["user_id"] == parent["user_id"]
                    and r.get("decision") == "violation"
                    and r.get("corrected_decision") != "safe"
                ]
                lifted = bool(
                    record
                    and record.get("incident_id") == iid
                    and not others
                    and await self.restore(
                        bot, actor, parent["chat_id"], parent["user_id"]
                    )
                )
                parent["correction_status"] = (
                    "restriction_restored"
                    if lifted
                    else "review_current_restrictions_required"
                )
            else:
                sample = self.incident_sample(parent)
                if sample is None:
                    parent["correction_status"] = "source_content_unavailable_no_action"
                    await self.persist(bot)
                    await query.message.reply_text(
                        "سُجل التصحيح؛ المحتوى غير متاح للتعلم الآمن. لم يُتخذ إجراء؛ راجع الأصل بصلاحيات Telegram المباشرة."
                    )
                    return
                child = copy.deepcopy(parent)
                child_id = hashlib.sha256(
                    f"{iid}:correction:{len(parent['corrections'])}".encode()
                ).hexdigest()[:20]
                child.update(
                    id=child_id,
                    decision=None,
                    cancelled=False,
                    kind="correction",
                    central_actor=True,
                    notices={},
                    parent_id=iid,
                    results={},
                    sample=sample,
                )
                self.state().setdefault("incidents", {})[child_id] = child
                await self.decide(bot, child, "violation", actor)
                parent["correction_status"] = child["status"]
            await self.persist(bot)
            self.event(
                parent["chat_id"],
                parent["user_id"],
                parent["message_id"],
                Verdict(
                    "safe" if decision == "safe" else "confirmed",
                    "central correction",
                    parent.get("model") or "",
                ),
                f"corrected_{decision}:{parent['correction_status']}",
                notify=False,
            )
            self.queue_review_refresh(bot, parent)
            await query.message.reply_text(
                f"سُجل تصحيح الطلب {iid} بواسطة {actor}: {parent['correction_status']}. الحذف لا يعيد Telegram التراجع عنه بهوية صاحبه."
            )

    async def member_update(self, update, context):
        change = getattr(update, "chat_member", None)
        if not change or not self.state():
            return
        target = change.new_chat_member.user.id
        record = self.state()["restrictions"].get(f"{change.chat.id}:{target}")
        if not record or record.get("status") == "restored":
            return
        try:
            own_id = (await context.bot.get_me()).id
            if not change.from_user or change.from_user.id != own_id:
                record["external_change"] = True
                self.h["save_state"](sync=True)
        except Exception:
            record["external_change"] = True
            self.h["save_state"](sync=True)

    def event(self, cid, uid, mid, verdict, status, *, notify=True):
        state = self.state()
        if state is None:
            return
        if self.mode(cid) == "OFF":
            notify = False
        self.trace("decision", cid, mid, level=verdict.level, status=status)
        base = self.incident_id(cid, mid)
        iid = state.get("message_incidents", {}).get(base, base)
        if (
            verdict.level == "confirmed"
            and self.mode(cid) == "ENFORCE"
            and status in ("restricted_deleted", "deleted_existing_restriction")
        ):
            notify = False
        existing = next(
            (
                e
                for e in reversed(state["events"])
                if e["chat_id"] == cid
                and e["message_id"] == mid
                and e.get("incident_id", base) == iid
            ),
            None,
        )
        if existing:
            existing.update(
                level=verdict.level,
                reason=verdict.reason,
                model=verdict.model,
                status=status,
            )
            if not notify:
                existing["notice_closed"] = True
            self.h["save_state"]()
            return
        state["events"].append(
            {
                "at": time.time(),
                "chat_id": cid,
                "user_id": uid,
                "message_id": mid,
                "incident_id": iid,
                "level": verdict.level,
                "reason": verdict.reason,
                "model": verdict.model,
                "status": status,
                "notice_closed": not notify,
            }
        )
        # Bounded private operational log, never deletes Telegram backup history.
        del state["events"][:-300]
        self.h["save_state"]()
        if notify:
            self.arm_notice(cid)

    def arm_notice(self, cid):
        queue = getattr(self.h["application"], "job_queue", None)
        if (
            self.mode(cid) != "OFF"
            and queue is not None
            and not queue.get_jobs_by_name(f"protection_notice_{cid}")
        ):
            queue.run_once(
                self.notify_job,
                when=0.01,
                data={"chat_id": cid},
                name=f"protection_notice_{cid}",
            )

    def restore_pending_notices(self):
        state = self.state()
        if state:
            for cid in {
                e["chat_id"] for e in state["events"] if not e.get("notice_closed")
            }:
                self.arm_notice(cid)

    async def notify_job(self, context):
        cid = context.job.data["chat_id"]
        lock = self.notice_group_locks.setdefault(cid, asyncio.Lock())
        if lock.locked() or self.mode(cid) == "OFF":
            return
        async with lock:
            state = self.state()
            if not state:
                return
            pending = [
                event
                for event in state["events"]
                if event["chat_id"] == cid and not event.get("notice_closed")
            ]
            if not pending:
                return
            permission_started = time.perf_counter()
            try:
                listed = await context.bot.get_chat_administrators(cid)
            except Exception as exc:
                self.trace(
                    "notification",
                    cid,
                    result="admin_lookup_failed",
                    error=api_failure(exc),
                )
                return
            self.measurements.add(
                "admin_lookup", (time.perf_counter() - permission_started) * 1000
            )
            humans, bots = {}, set()
            for member in listed:
                user = getattr(member, "user", None)
                if not user:
                    continue
                if user.is_bot:
                    bots.add(user.id)
                elif getattr(member, "status", "administrator") in (
                    "creator",
                    "administrator",
                ):
                    humans[user.id] = user
                    self.remember_actor(user, cid)
            for uid in bots:
                humans.pop(uid, None)
            events = pending[:5]
            plan = {}
            for event in events:
                for uid in sorted(humans):
                    if str(uid) not in event.get("notice_attempts", {}):
                        event.setdefault("notice_attempts", {})[str(uid)] = "pending"
                        plan.setdefault(uid, []).append(event)
            if plan and not await self.persist(context.bot, wait_remote=False):
                for uid, batch in plan.items():
                    for event in batch:
                        event["notice_attempts"].pop(str(uid), None)
                return
            counts = {"sent": 0, "failed": 0}
            revoked = set()

            async def deliver(uid, batch):
                for event in batch:
                    iid = event.get(
                        "incident_id", self.incident_id(cid, event["message_id"])
                    )
                    incident = state.get("incidents", {}).get(iid)
                    if self.mode(cid) == "OFF":
                        event["notice_attempts"][str(uid)] = "cancelled"
                        continue
                    if not await self.authorized(
                        context.bot, uid, cid, group_only=True
                    ):
                        revoked.add(uid)
                        event["notice_attempts"][str(uid)] = "revoked"
                        continue
                    if not incident:
                        event["notice_attempts"][str(uid)] = "source_unavailable"
                        continue

                    async def send(**kwargs):
                        if self.mode(cid) == "OFF" or not await self.authorized(
                            context.bot, uid, cid, group_only=True
                        ):
                            return None
                        if self.mode(cid) == "OFF" or (
                            incident.get("decision")
                            and (
                                incident.get("actor_id")
                                or incident.get("status")
                                in ("restricted_deleted", "safe_no_action")
                            )
                        ):
                            return None
                        text, keyboard = self.review_message([iid])
                        started = time.perf_counter()
                        sent = await context.bot.send_message(
                            text=text,
                            reply_markup=keyboard,
                            disable_web_page_preview=True,
                            disable_notification=True,
                            parse_mode="HTML",
                            **kwargs,
                        )
                        self.measurements.add(
                            "telegram_send", (time.perf_counter() - started) * 1000
                        )
                        return sent

                    try:
                        sent = await self.private_request(context.bot, uid, send)
                        if sent is None:
                            event["notice_attempts"][str(uid)] = "cancelled"
                            continue
                        counts["sent"] += 1
                        self.trace(
                            "notification",
                            cid,
                            event["message_id"],
                            recipient=uid,
                            result="accepted",
                        )
                        event["notice_attempts"][str(uid)] = "sent"
                        incident.setdefault("notices", {})[str(uid)] = {
                            "message_id": sent.message_id,
                            "ids": [iid],
                        }
                        began = self.arrivals.get((cid, event["message_id"]))
                        if began is not None:
                            self.measurements.add(
                                "notification_acceptance",
                                (time.perf_counter() - began["started"]) * 1000,
                            )
                        self.h["save_state"](sync=True)
                        if incident.get("decision"):
                            self.queue_review_refresh(context.bot, incident)
                    except Exception as exc:
                        counts["failed"] += 1
                        event["notice_attempts"][str(uid)] = "failed_or_uncertain"
                        event.setdefault("notice_errors", {})[str(uid)] = api_failure(
                            exc
                        )
                        self.trace(
                            "notification",
                            cid,
                            event["message_id"],
                            recipient=uid,
                            result="failed_or_uncertain",
                            error=api_failure(exc),
                        )

            await asyncio.gather(*(deliver(uid, batch) for uid, batch in plan.items()))
            for event in events:
                event["notice_closed"] = True
            self.trace(
                "notification_summary",
                cid,
                listed=len(listed),
                eligible=len(humans),
                excluded_bots=len(bots),
                excluded_roles=len(revoked),
                **counts,
            )
            await self.persist(context.bot, wait_remote=False)
            if self.mode(cid) != "OFF" and any(
                event["chat_id"] == cid and not event.get("notice_closed")
                for event in state["events"]
            ):
                queue = self.h["application"].job_queue
                for job in queue.get_jobs_by_name(f"protection_notice_{cid}"):
                    job.schedule_removal()
                self.arm_notice(cid)

    async def intake(self, update, context):
        """Nonblocking handler in its own handler group; publishing never stops."""
        try:
            message, user, chat = (
                update.effective_message,
                update.effective_user,
                update.effective_chat,
            )
            if message and chat:
                now = time.perf_counter()
                arrival = self.arrivals.setdefault(
                    (chat.id, message.message_id), {"started": now, "queued": now}
                )
                self.measurements.add("queue_wait", (now - arrival["queued"]) * 1000)
                while len(self.arrivals) > 2048:
                    self.arrivals.popitem(last=False)
                self.trace("intake", chat.id, message.message_id, kind=chat.type)
            if (
                not message
                or (not user and not getattr(message, "sender_chat", None))
                or chat.type not in ("group", "supergroup")
                or self.mode(chat.id) == "OFF"
                or self.h["_release_locked"]()
                or self.service_message(message)
                or (user and user.id == getattr(context.bot, "id", None))
            ):
                return
            sender = getattr(message, "sender_chat", None)
            if (user and self.h["_is_bot_owner"](user.id)) or (
                sender and sender.id == chat.id
            ):
                return
            if (chat.id, message.message_id) in self.h["message_to_campaign"]:
                return
            if getattr(message, "text", "") in ("ok", "ok25s") or (
                getattr(message, "text", "") or ""
            ).startswith("/"):
                return
            key = (chat.id, message.message_id, getattr(message, "edit_date", None))
            if key in self.seen:
                return
            self.seen[key] = time.monotonic()
            while len(self.seen) > 2048:
                self.seen.popitem(last=False)
            sample = content(message)
            self.remember_source(message, chat.id, user, sender, sample)
            sample["sender_kind"] = (
                "channel"
                if sender
                else ("bot" if getattr(user, "is_bot", False) else "user")
            )
            sample["sender_chat_id"] = sender.id if sender else None
            self.queue.put_nowait(
                (
                    chat.id,
                    user.id if user and not sender else 0,
                    message.message_id,
                    sample,
                    self.generation,
                    time.monotonic(),
                )
            )
            if self.worker is None or self.worker.done():
                self.worker = self.h["_background_task"](
                    self.drain(context.bot), service=True
                )
        except Exception as exc:
            # Full queue/unavailable content/analysis errors never punish anyone.
            self.h["logger"].warning(
                "protection_intake_failed_open error=%s", type(exc).__name__
            )

    async def drain(self, bot):
        async def work(item):
            cid, uid, _, sample, *_ = item
            key = (cid, uid or sample.get("sender_chat_id"))
            lock = self.sender_work.setdefault(key, asyncio.Lock())
            try:
                async with lock:
                    await self.process(bot, *item)
            except Exception as exc:
                self.h["logger"].warning(
                    "protection_analysis_failed_open error=%s", type(exc).__name__
                )
            finally:
                self.queue.task_done()

        while not self.queue.empty():
            batch = [self.queue.get_nowait() for _ in range(min(4, self.queue.qsize()))]
            await asyncio.gather(*(work(item) for item in batch))
            self.sender_work.clear()
            await asyncio.sleep(0)

    async def eligible(self, bot, cid, uid, generation, incident=None):
        if incident is None:
            allowed = (
                generation == self.generation
                and self.mode(cid) == "ENFORCE"
                and not self.h["_release_locked"]()
            )
        else:
            allowed = self.execution_enabled(incident, generation)
        if not allowed or self.h["_is_bot_owner"](uid):
            return None
        member = await bot.get_chat_member(cid, uid)
        return member if member.status in ("member", "restricted") else None

    async def api(self, method, guard, **kwargs):
        from telegram.error import RetryAfter

        for attempt in range(2):
            delay = max(0, self.next_api_at - time.monotonic())
            await asyncio.sleep(delay)
            self.measurements.add("telegram_wait", delay * 1000)
            if not await guard():
                return False
            try:
                started = time.perf_counter()
                try:
                    result = await method(**kwargs)
                finally:
                    self.measurements.add(
                        "telegram_action_api", (time.perf_counter() - started) * 1000
                    )
                self.next_api_at = time.monotonic() + 1.1
                return result is True
            except RetryAfter as exc:
                seconds = (
                    exc.retry_after.total_seconds()
                    if hasattr(exc.retry_after, "total_seconds")
                    else float(exc.retry_after)
                )
                self.next_api_at = time.monotonic() + max(seconds, 1.1)
                if attempt:
                    return False
        return False

    async def process(self, bot, cid, uid, mid, sample, generation, received):
        started = time.perf_counter()
        if (
            generation != self.generation
            or self.mode(cid) == "OFF"
            or self.h["_release_locked"]()
            or time.monotonic() - received > 90
        ):
            return
        state = self.state()
        actor = ("user", uid) if uid else ("channel", sample.get("sender_chat_id"))
        fpkey = (cid, actor, sample["fingerprint"])
        repeated = time.monotonic() - self.fingerprints.get(fpkey, float("-inf")) < 45
        self.fingerprints[fpkey] = time.monotonic()
        while len(self.fingerprints) > 2048:
            self.fingerprints.popitem(last=False)
        rules = {
            key: value
            for key, value in state["models"].items()
            if value.get("scope") == "global"
            and value.get("status") == "approved"
            or value.get("exact_chats")
        }
        knowledge = self.knowledge()
        analysed = time.perf_counter()
        verdict = await asyncio.to_thread(
            classify, sample, rules, cid, repeated, knowledge
        )
        fragment_key = (cid, actor)
        fragments = [
            (stamp, msg, body)
            for stamp, msg, body in self.fragments.get(fragment_key, [])
            if time.monotonic() - stamp <= 45 and msg != mid
        ]
        fragments.append((time.monotonic(), mid, sample.get("text", "")[:2048]))
        self.fragments[fragment_key] = fragments[-3:]
        self.fragments.move_to_end(fragment_key)
        while len(self.fragments) > 256:
            self.fragments.popitem(last=False)
        if verdict.level == "safe" and len(fragments) > 1:
            joined = "\n".join(body for _, _, body in fragments)
            combined = {**sample, "text": joined}
            context = await asyncio.to_thread(
                classify, combined, {}, cid, False, knowledge
            )
            if context.level == "suspect":
                verdict = Verdict("suspect", "fragmented_sender_context")
                sample = {
                    **sample,
                    "context": [body for _, _, body in fragments],
                    "context_message_ids": [message for _, message, _ in fragments],
                }
        self.measurements.add("analysis", (time.perf_counter() - analysed) * 1000)
        self.trace(
            "classification",
            cid,
            mid,
            level=verdict.level,
            reason=verdict.reason or "no_actionable_context",
        )
        if verdict.level == "safe":
            return
        if sample.get("sender_kind") == "bot" and uid == (await bot.get_me()).id:
            return
        if sample.get("sender_kind") != "channel":
            permission_started = time.perf_counter()
            member = await bot.get_chat_member(cid, uid)
            self.measurements.add(
                "member_lookup", (time.perf_counter() - permission_started) * 1000
            )
            if member.status not in ("member", "restricted"):
                return
        if generation != self.generation or self.mode(cid) == "OFF":
            return
        incident = self.incident(cid, uid, mid, sample, kind="automatic")
        incident["category"] = (
            verdict.reason if verdict.reason in adaptive.CATEGORIES else "unsolicited"
        )
        incident["review_reason"] = verdict.reason
        incident.setdefault("timing_ms", {})["processing"] = (
            time.perf_counter() - started
        ) * 1000
        if incident.get("decision"):
            return
        if verdict.level != "confirmed" or self.mode(cid) == "MONITOR":
            self.event(cid, uid, mid, verdict, "review_only")
            await self.persist(bot, wait_remote=False)
            self.queue_review_refresh(bot, incident)
        else:
            await self.decide(bot, incident, "violation", 0, verdict=verdict)
        self.measurements.add("processing", (time.perf_counter() - started) * 1000)

    async def enforce_incident(self, bot, incident, verdict, generation):
        cid, uid, mid = incident["chat_id"], incident["user_id"], incident["message_id"]
        results = incident.setdefault("results", {})
        if not uid or incident.get("sender_kind") == "channel":
            incident["status"] = "sender_identity_unavailable"
            return
        origin = incident.get("source")
        if not origin or origin.get("generation") != self.generation:
            incident["status"] = "stale_source_no_action"
            return
        async with self.lock:
            member = await self.eligible(bot, cid, uid, generation, incident)
            if member is None:
                incident["status"] = "mode_changed_or_member_exempt"
                return
            current_source = self.sources.get(f"{cid}:{mid}")
            if not current_source or current_source["proof"] != incident["proof"]:
                incident["status"] = "source_changed_no_action"
                return
            chat, me = await bot.get_chat(cid), await bot.get_me()
            if getattr(chat, "type", "supergroup") != "supergroup":
                incident["status"] = "supergroup_required"
                return
            rights = await bot.get_chat_member(cid, me.id)
            if (
                rights.status != "administrator"
                or not getattr(rights, "can_delete_messages", False)
                or not getattr(rights, "can_restrict_members", False)
            ):
                incident["status"] = "missing_bot_rights"
                return
            key = f"{cid}:{uid}"
            state = self.state()
            record = state["restrictions"].get(key)
            until = getattr(member, "until_date", 0)
            until = until.timestamp() if hasattr(until, "timestamp") else until
            own_restriction = bool(
                record
                and record.get("restriction_confirmed") is True
                and not record.get("external_change")
                and member.status == "restricted"
                and not until
                and all(getattr(member, name, None) is False for name in PERMISSIONS)
            )
            if member.status == "restricted" and not own_restriction:
                incident["status"] = "previous_permissions_unavailable"
                return  # Never take ownership of a restriction imposed elsewhere.
            if own_restriction:
                results["restrict"] = True
            else:
                defaults = getattr(chat, "permissions", None)
                previous = {name: getattr(defaults, name, None) for name in PERMISSIONS}
                if any(type(value) is not bool for value in previous.values()):
                    incident["status"] = "previous_permissions_unavailable"
                    return
                record = {
                    "chat_id": cid,
                    "user_id": uid,
                    "message_id": mid,
                    "previous": previous,
                    "previous_until": 0,
                    "previous_status": member.status,
                    "status": "pending",
                    "reason": verdict.reason,
                    "model": verdict.model,
                    "at": time.time(),
                    "incident_id": incident["id"],
                    "actor_id": incident.get("actor_id", 0),
                    "restriction_confirmed": False,
                }
                state["restrictions"][key] = record
            if not await self.persist(bot, wait_remote=False):
                incident["status"] = "checkpoint_failed"
                return

            async def guard():
                active = self.state()
                model = active["models"].get(verdict.model) if active else None
                source = self.sources.get(f"{cid}:{mid}")
                if (
                    not model
                    or not model.get("enabled")
                    or not self.execution_enabled(incident, generation)
                ):
                    return False
                if source and source["proof"] != incident["proof"]:
                    return False
                actor = incident.get("actor_id")
                if (
                    actor
                    and not await self.authorized(bot, actor, cid, group_only=True)
                    and not (
                        incident.get("central_actor") and await self.central(bot, actor)
                    )
                ):
                    return False
                fresh = await self.eligible(bot, cid, uid, generation, incident)
                if (
                    operation == "restrict"
                    and fresh
                    and fresh.status == "restricted"
                    and not record.get("restriction_confirmed")
                ):
                    return False
                bot_rights = await bot.get_chat_member(cid, me.id)
                return bool(
                    fresh
                    and self.execution_enabled(incident, generation)
                    and (
                        not self.sources.get(f"{cid}:{mid}")
                        or self.sources[f"{cid}:{mid}"]["proof"] == incident["proof"]
                    )
                    and bot_rights.status == "administrator"
                    and getattr(bot_rights, "can_delete_messages", False)
                    and getattr(bot_rights, "can_restrict_members", False)
                )

            from telegram import ChatPermissions

            operations = (
                ["delete", "command", "restrict"]
                if incident.get("command_message_id")
                else ["restrict", "delete"]
            )
            for operation in operations:
                if results.get(operation) is True:
                    continue
                incident["pending_operation"] = operation
                if not await self.persist(bot, wait_remote=False):
                    incident["status"] = "checkpoint_failed"
                    return
                started = time.perf_counter()
                try:
                    if operation == "restrict":
                        ok = await self.api(
                            bot.restrict_chat_member,
                            guard,
                            chat_id=cid,
                            user_id=uid,
                            permissions=ChatPermissions(
                                **dict.fromkeys(PERMISSIONS, False)
                            ),
                            use_independent_chat_permissions=True,
                            until_date=0,
                        )
                    else:
                        ok = await self.api(
                            bot.delete_message,
                            guard,
                            chat_id=cid,
                            message_id=mid
                            if operation == "delete"
                            else incident["command_message_id"],
                        )
                    results[operation] = ok is True
                    self.trace(
                        "action",
                        cid,
                        mid,
                        operation=operation,
                        result="confirmed" if ok else "not_confirmed",
                    )
                    if operation == "restrict" and ok:
                        record["restriction_confirmed"] = True
                        record["status"] = "restricted"
                    if not ok:
                        incident["status"] = "action_incomplete"
                        break
                except Exception as exc:
                    results[operation] = None
                    incident["status"] = "action_uncertain"
                    incident["failure_reason"] = api_failure(exc)
                    break
                finally:
                    duration = (time.perf_counter() - started) * 1000
                    self.measurements.add(operation, duration)
                    incident.setdefault("timing_ms", {})[operation] = duration
                    await self.persist(bot, wait_remote=False)
            if results.get("restrict") and results.get("delete"):
                incident["status"] = (
                    "restricted_deleted"
                    if not incident.get("command_message_id") or results.get("command")
                    else "action_incomplete"
                )
            record["status"] = (
                "restricted_deleted"
                if results.get("restrict") and results.get("delete")
                else "restricted_delete_unconfirmed"
                if results.get("restrict")
                else "not_confirmed"
            )
            incident.pop("pending_operation", None)
            incident["executed_at"] = time.time()
            self.event(
                cid,
                uid,
                mid,
                verdict,
                incident["status"],
                notify=not incident.get("actor_id")
                and incident["status"] != "restricted_deleted",
            )
            await self.persist(bot, wait_remote=False)

    async def restore(self, bot, actor, cid, uid):
        from telegram import ChatPermissions

        if not await self.authorized(bot, actor, cid) and not await self.central(
            bot, actor
        ):
            return False
        async with self.lock:
            state = self.state()
            record = state["restrictions"].get(f"{cid}:{uid}") if state else None
            if not record or record["status"] == "restored":
                return False
            if record.get("external_change"):
                return False
            confirmed = record.get("restriction_confirmed")
            if confirmed is not True and not (
                confirmed is None
                and record.get("status")
                in ("restricted", "restricted_deleted", "restricted_delete_unconfirmed")
            ):
                return False
            member = await bot.get_chat_member(cid, uid)
            if member.status not in ("member", "restricted"):
                return False
            if member.status == "member":
                # A human already lifted it. Do not send a new permission edit.
                record["status"] = "restored"
                return await self.persist(bot)
            # Do not overwrite subsequent restrictions imposed by a human admin.
            if member.status == "restricted" and any(
                getattr(member, key, None) is not False for key in PERMISSIONS
            ):
                return False
            until = record.get("previous_until") or 0
            permissions = record["previous"].copy()
            chat = await bot.get_chat(cid)
            defaults = getattr(chat, "permissions", None)
            if defaults is None:
                return False
            if record.get("previous_status") == "member" or (
                until and until < time.time()
            ):
                permissions = {key: getattr(defaults, key, None) for key in PERMISSIONS}
                until = 0
            else:
                # Never exceed the group's current default rights.
                permissions = {
                    key: bool(value and getattr(defaults, key, False))
                    for key, value in permissions.items()
                }
            if any(type(value) is not bool for value in permissions.values()):
                return False

            async def guard():
                if not await self.authorized(
                    bot, actor, cid
                ) and not await self.central(bot, actor):
                    return False
                current = await bot.get_chat_member(cid, uid)
                until = getattr(current, "until_date", 0)
                until = until.timestamp() if hasattr(until, "timestamp") else until
                return (
                    current.status == "restricted"
                    and not until
                    and all(getattr(current, key, None) is False for key in PERMISSIONS)
                )

            record["restore_pending"] = True
            if not await self.persist(bot):
                return False
            result = await self.api(
                bot.restrict_chat_member,
                guard,
                chat_id=cid,
                user_id=uid,
                permissions=ChatPermissions(**permissions),
                use_independent_chat_permissions=True,
                until_date=int(until),
            )
            if result:
                record["status"] = "restored"
                record.pop("restore_pending", None)
                return await self.persist(bot)
            return False

    def markup(self, rows):
        return self.h["InlineKeyboardMarkup"](
            [
                [
                    self.h["InlineKeyboardButton"](text, callback_data=data)
                    for text, data in row
                ]
                for row in rows
            ]
        )

    def log_line(self, event, cid):
        request = (
            self.state()
            .get("incidents", {})
            .get(event.get("incident_id", self.incident_id(cid, event["message_id"])))
        )
        stamp = self.saudi_time(event["at"])
        return f"{stamp} · " + (
            self.outcome(request)
            if request
            else f"{human(event['level'])} · {human(event['status'])}"
        )

    async def menu(self, update, context):
        uid = update.effective_user.id
        if update.effective_chat.type != "private":
            return
        allowed = []
        for cid, chat in list(self.h["known_chats"].items()):
            if chat.get("type") in ("group", "supergroup") and await self.authorized(
                context.bot, uid, cid
            ):
                allowed.append(cid)
        central = await self.central(context.bot, uid)
        if central:
            allowed = [
                cid
                for cid, chat in self.h["known_chats"].items()
                if chat.get("type") in ("group", "supergroup")
            ]
        if not allowed and not central:
            return
        await context.bot.send_message(
            chat_id=uid,
            text=adaptive.TITLE + " — الوضع الافتراضي: الحماية متوقفة.",
            reply_markup=self.root_keyboard(allowed, owner=central),
        )

    def root_keyboard(self, allowed, page=0, owner=False):
        page = max(0, min(page, max(0, (len(allowed) - 1) // 10)))
        rows = [[("⛔ إيقاف فوري لكل المجموعات", "protect:stop")]] if owner else []
        for cid in allowed[page * 10 : page * 10 + 10]:
            title = self.group_title(cid)[:42]
            rows.append([(f"{title} · {self.mode_label(cid)}", f"protect:group:{cid}")])
        navigation = []
        if page:
            navigation.append(("◀️", f"protect:home:{page - 1}"))
        if (page + 1) * 10 < len(allowed):
            navigation.append(("▶️", f"protect:home:{page + 1}"))
        if navigation:
            rows.append(navigation)
        if owner:
            rows.insert(1, [("قاعدة المعرفة والتعلم", "protect:knowledge:0")])
            rows.append([("رجوع", "panel:back")])
        return self.markup(rows)

    async def callback(self, update, context):
        query = update.callback_query
        uid, data = query.from_user.id, query.data.split(":")
        if query.message.chat_id != uid or self.h["_release_locked"]():
            await query.answer("غير متاح هنا", show_alert=True)
            return
        active = self.h.get("_ACTIVE_ADMIN_UI", {}).get(uid)
        review_action = data[1] in ("ack", "decision", "open")
        if (
            active
            and not review_action
            and active != (query.message.chat_id, query.message.message_id)
        ):
            await query.answer("هذه الواجهة قديمة؛ استخدم أحدث قائمة.", show_alert=True)
            try:
                await query.edit_message_reply_markup(reply_markup=None)
            except Exception:
                pass
            return
        await query.answer()
        try:
            await self._callback(query, context, uid, data)
        except Exception:
            await query.message.reply_text(
                "تعذر إتمام العملية؛ لم يُعلن نجاحها. الحماية لا تنفذ عند الخطأ."
            )

    async def _callback(self, query, context, uid, data):
        action = data[1]
        central = await self.central(context.bot, uid)
        if action == "open":
            incident = (
                self.state().get("incidents", {}).get(data[2]) if self.state() else None
            )
            if not incident or len(data) != 4 or data[3] != incident["proof"][:10]:
                await query.message.reply_text("المراجعة غير متاحة أو تغيرت الرسالة.")
                return
            cid = incident["chat_id"]
            if self.mode(cid) == "OFF":
                await query.message.reply_text(
                    "الحماية متوقفة؛ المراجعات القديمة لا تنفذ قرارات جديدة."
                )
                return
            if not await self.authorized(context.bot, uid, cid, group_only=True):
                await query.message.reply_text("لم تعد مخولًا بمراجعة هذه المجموعة.")
                return
            if str(cid).startswith("-100"):
                link = f"https://t.me/c/{str(cid)[4:]}/{incident['message_id']}"
                keyboard = self.h["InlineKeyboardMarkup"](
                    [
                        [
                            self.h["InlineKeyboardButton"](
                                "مشاهدة الرسالة الأصلية", url=link
                            )
                        ]
                    ]
                )
                await query.message.reply_text(
                    "فتح الرسالة في مجموعتها، إن كانت ما زالت متاحة:",
                    reply_markup=keyboard,
                )
            else:
                await query.message.reply_text(
                    "لا يتوفر رابط مباشر موثوق لهذه المجموعة؛ راجع الرسالة الأصلية بالرد عليها داخل المجموعة."
                )
            return
        if action == "ack":
            incident = (self.state() or {}).get("incidents", {}).get(data[2])
            if (
                not incident
                or len(data) != 4
                or not incident.get("decision")
                or data[3] != incident["proof"][:10]
            ):
                return
            record = incident.get("notices", {}).get(str(uid))
            if (
                record
                and record["message_id"] == query.message.message_id
                and await self.authorized(
                    context.bot, uid, incident["chat_id"], group_only=True
                )
            ):
                await context.bot.delete_message(
                    chat_id=uid, message_id=record["message_id"]
                )
                incident["notices"].pop(str(uid), None)
                await self.persist(context.bot, wait_remote=False)
            return
        if action == "decision":
            incident = (
                self.state().get("incidents", {}).get(data[2]) if self.state() else None
            )
            if not incident or len(data) != 5 or data[4] != incident["proof"][:10]:
                await query.message.reply_text(
                    "الطلب غير متاح أو تغير محتواه؛ لم يُتخذ إجراء."
                )
                return
            if not await self.authorized(
                context.bot, uid, incident["chat_id"], group_only=True
            ):
                await query.message.reply_text("لم تعد مخولًا بمراجعة هذه المجموعة.")
                return
            self.remember_actor(query.from_user, incident["chat_id"])
            if data[4] != incident["proof"][:10]:
                await query.message.reply_text(
                    "تغير محتوى الرسالة؛ راجع البطاقة المحدثة قبل اتخاذ قرار."
                )
                return
            decision = data[3]
            if decision not in ("safe", "violation"):
                return
            if self.mode(incident["chat_id"]) == "OFF":
                await query.message.reply_text(
                    "الحماية متوقفة؛ لم ينفذ إجراء أو تعلم جديد."
                )
                return
            # Record this private card as well when opened from the group log.
            incident.setdefault("notices", {}).setdefault(
                str(uid),
                {"message_id": query.message.message_id, "ids": [incident["id"]]},
            )
            await self.decide(context.bot, incident, decision, uid)
            self.queue_review_refresh(context.bot, incident)
            return
        if action == "correct":
            if central and len(data) == 4:
                await self.correct(query, context.bot, uid, data[2], data[3])
            return
        if action in ("rules", "rule"):
            if not central:
                return
            await self.rule_control(query, context, uid, data)
            return
        if action in ("knowledge", "entry"):
            if central:
                await self.knowledge_control(query, context.bot, uid, data)
            return
        if action == "discard":
            self.pending.pop(uid, None)
            await query.message.reply_text("أُلغي النموذج.")
            return
        if action == "targets":
            pending = self.pending.get(uid)
            if (
                pending
                and pending["expires"] > time.monotonic()
                and uid not in self.h["sessions"]
            ):
                await self.training_targets(
                    query.message, context.bot, uid, pending, int(data[2])
                )
            return
        if action == "stop":
            if not central:
                return
            self.generation += 1
            self.armed.clear()
            self.initialized()["enabled"] = False  # Immediate, before any await.
            ok = await self.persist(context.bot)
            await query.message.reply_text(
                "الحماية معطلة؛ القيود السابقة باقية."
                + (" تم الحفظ." if ok else " تعذر تأكيد الحفظ البعيد.")
            )
            return
        if action == "home":
            allowed = [
                cid
                for cid, chat in list(self.h["known_chats"].items())
                if chat.get("type") in ("group", "supergroup")
                and await self.authorized(context.bot, uid, cid)
            ]
            if central:
                allowed = [
                    cid
                    for cid, chat in self.h["known_chats"].items()
                    if chat.get("type") in ("group", "supergroup")
                ]
            if allowed or central:
                await self.h["_panel_replace"](
                    query,
                    adaptive.TITLE,
                    reply_markup=self.root_keyboard(
                        allowed,
                        int(data[2]) if len(data) > 2 else 0,
                        central,
                    ),
                )
            return
        cid = int(data[2])
        if not central and not await self.authorized(context.bot, uid, cid):
            return
        if action in ("mode", "review", "models", "disable", "delete") and not central:
            return
        if action == "train_target":
            pending = self.pending.get(uid)
            if (
                not pending
                or pending["expires"] <= time.monotonic()
                or uid in self.h["sessions"]
                or len(data) != 4
                or data[3] != pending.get("token")
            ):
                return
            pending["chat_id"] = cid
            await self.confirm_sample(query.message, pending)
            return
        if action == "cleanup":
            group = self.initialized()["groups"].setdefault(
                str(cid), {"mode": "OFF", "monitor_reviewed": False}
            )
            previous = group.get("service_cleanup", False)
            group["service_cleanup"] = previous is not True
            ok = await self.persist(context.bot)
            if not ok:
                group["service_cleanup"] = previous
                self.h["save_state"](sync=True)
            await query.message.reply_text(
                (
                    "حُفظ تنظيف إشعارات النظام: "
                    + ("مفعّل" if self.cleanup_enabled(cid) else "متوقف")
                )
                if ok
                else "تعذر تأكيد حفظ التغيير؛ بقي الإعداد السابق."
            )
            return
        if action == "mode":
            mode = data[3]
            if mode not in ("OFF", "MONITOR", "ENFORCE"):
                return
            if mode == "ENFORCE":
                chat = await context.bot.get_chat(cid)
                if getattr(chat, "type", None) != "supergroup":
                    await query.message.reply_text(
                        "التقييد متاح للمجموعات الفائقة فقط؛ لم يتغير الوضع."
                    )
                    return
            if not await self.central(context.bot, uid):
                return
            state = self.initialized()
            self.generation += 1
            operation_generation = self.generation
            group = state["groups"].setdefault(str(cid), {"mode": "OFF"})
            if mode == "ENFORCE" and not group.get("monitor_reviewed"):
                await query.message.reply_text(
                    "فعّل المراقبة فقط أولاً، ثم افتح السجل واعتمد مراجعته قبل الحماية الفعلية."
                )
                return
            group["mode"] = mode
            if mode == "MONITOR":
                group["monitor_reviewed"] = False
                self.knowledge(create=True)
            if mode != "OFF":
                state["enabled"] = True
            self.armed.discard(cid)
            # Do not arm destructive actions before durable settings commit.
            ok = await self.persist(context.bot)
            may_arm = ok and mode == "ENFORCE" and await self.central(context.bot, uid)
            current_operation = (
                self.generation == operation_generation and self.state() is state
            )
            if (
                may_arm
                and current_operation
                and group["mode"] == mode
                and state["enabled"]
            ):
                self.armed.add(cid)
            elif not ok and mode != "OFF" and current_operation:
                group["mode"] = "OFF"
                self.h["save_state"](sync=True)
            await query.message.reply_text(
                f"الحالة الفعلية: {self.mode_label(cid)}"
                + (" — حُفظت." if ok else " — تعذر تأكيد الحفظ.")
            )
        elif action == "review":
            state = self.initialized()
            group = state["groups"].get(str(cid), {})
            if self.mode(cid) != "MONITOR":
                return
            group["monitor_reviewed"] = True
            ok = await self.persist(context.bot)
            if not ok:
                group["monitor_reviewed"] = False
            await query.message.reply_text(
                "تم اعتماد مراجعة المراقبة." if ok else "لم يتأكد حفظ المراجعة."
            )
        elif action == "add":
            if uid in self.h["sessions"]:
                await query.message.reply_text(
                    "أنهِ جلسة النشر أولاً؛ المحتوى داخلها للنشر فقط."
                )
                return
            self.pending[uid] = {"chat_id": cid, "expires": time.monotonic() + 600}
            await query.message.reply_text(
                "حوّل الرسالة المخالفة؛ تعالج حسب صلاحيتك ووضع المجموعة، دون تخمين مصدرها أو طلب اعتماد إضافي.",
                reply_markup=self.markup([[("إلغاء", f"protect:cancel:{cid}")]]),
            )
            return
        elif action in ("approve", "cancel"):
            pending = self.pending.pop(uid, None)
            if (
                action == "approve"
                and pending
                and pending["chat_id"] == cid
                and pending["expires"] > time.monotonic()
                and uid not in self.h["sessions"]
                and len(data) == 4
                and data[3] == pending.get("token")
            ):
                sample = pending.get("sample")
                if not sample:
                    return
                await self.submit(query, context.bot, uid, cid, sample)
        elif action in ("disable", "delete", "models"):
            # Old controls resolve to the same central rule implementation.
            if action == "models":
                await self.rule_control(query, context, uid, ["protect", "rules", "0"])
            else:
                await self.rule_control(
                    query, context, uid, ["protect", "rule", data[3], action]
                )
            return
        elif action == "restore":
            ok = await self.restore(context.bot, uid, cid, int(data[3]))
            await query.message.reply_text(
                "تم رفع قيد البوت وحفظ الصلاحيات المستعادة."
                if ok
                else "لم يُؤكد رفع القيود؛ راجع الصلاحيات والسجل دون تكرار آلي."
            )
        elif action == "help":
            await query.message.reply_text(
                adaptive.TITLE + "\n"
                "الحماية متوقفة: لا رصد أو تعلم أو تنفيذ جديد.\n"
                "المراقبة مفعلة: رصد ومراجعة دون عقوبة تلقائية؛ قرار المشرف بالخاص أو /x يسمح بالمعالجة اليدوية.\n"
                "الحماية نشطة: تنفيذ صامت للمطابقة المؤكدة ومراجعة بقية الحالات.\n"
                "رد على الأصل بـ /x: حذف الأصل ورد المشرف وتقييد الإرسال وحفظ التعلم؛ النجاح في السجل فقط.\n"
                "التحويل بالخاص خارج جلسة النشر يتطلب مصدرًا موثوقًا؛ إن تعذر الربط استخدم /x.\n"
                "الإيقاف الفوري يمنع الإجراءات الجديدة ولا يرفع القيود السابقة. بعد التشغيل يلزم إعادة تفعيل التنفيذ التلقائي يدويًا.\n"
                "البطاقات خاصة بمشرفي المجموعة؛ أول قرار يغلقها. زر حسنا يغلق نسختك فقط.\n"
                "التحليل محلي بمؤشرات سياقية؛ ليس فهمًا لغويًا شاملاً، ولا قراءة لمحتوى الصور أو فتحًا للروابط.\n"
                "الحفظ المحلي ليس تأكيدًا للحفظ البعيد؛ راجع سجل النسخ الخاصة."
            )
            return
        elif action == "metrics":
            if not central:
                return
            names = {
                "webhook": "استقبال التحديث",
                "queue_wait": "انتظار المعالج",
                "analysis": "التحليل",
                "member_lookup": "تحقق العضوية",
                "admin_lookup": "جلب المشرفين",
                "processing": "المعالجة الداخلية",
                "notification_acceptance": "قبول إشعار المراجعة",
                "telegram_private_api": "طلب خاص لتليجرام",
                "manual_decision": "قرار المشرف",
                "automatic_execution": "التنفيذ التلقائي",
                "x_command": "تنفيذ /x",
                "delete": "حذف الأصل",
                "command": "حذف رد المشرف",
                "restrict": "تقييد الإرسال",
            }
            lines = [
                adaptive.TITLE,
                "قياسات هذه الجلسة بالمللي ثانية: الوسيط / المئين ٩٥ / الأعلى",
            ]
            for stage, values in self.measurements.report().items():
                lines.append(
                    f"{names.get(stage, 'مرحلة معالجة')}: {values['p50_ms']:.1f} / {values['p95_ms']:.1f} / {values['max_ms']:.1f} · عينات {values['samples']}"
                )
            lines.append(
                "قبول تليجرام لا يثبت وصول الإشعار إلى جهاز المشرف. زمن الشبكة والبدء البارد غير مضمونين."
            )
            await self.h["_panel_replace"](
                query,
                "\n".join(lines),
                reply_markup=self.markup([[("رجوع", f"protect:group:{cid}")]]),
            )
            return
        elif action == "view":
            incident = (self.state() or {}).get("incidents", {}).get(data[3])
            if not incident or incident["chat_id"] != cid:
                return
            if not await self.authorized(context.bot, uid, cid, group_only=True):
                return
            text, keyboard = self.review_message([incident["id"]])
            await query.message.edit_text(
                text=text,
                reply_markup=keyboard,
                parse_mode="HTML",
                disable_web_page_preview=True,
            )
            incident.setdefault("notices", {})[str(uid)] = {
                "message_id": query.message.message_id,
                "ids": [incident["id"]],
            }
            await self.persist(context.bot, wait_remote=False)
            return
        elif action in ("log", "accounts"):
            state = self.state() or {}
            page = max(0, int(data[3]) if len(data) > 3 else 0)
            rows, lines = [], [adaptive.TITLE, f"المجموعة: {self.group_title(cid)}"]
            if action == "accounts":
                entries = [
                    r
                    for r in state.get("restrictions", {}).values()
                    if r["chat_id"] == cid and r["status"] != "restored"
                ]
                lines.append(
                    "الحسابات المقيدة بواسطة البوت — الاستعادة تتحقق من القيود الحالية."
                )
                for record in entries[page * 10 : page * 10 + 10]:
                    name = await self.member_name(context.bot, cid, record["user_id"])
                    rows.append(
                        [
                            (
                                f"رفع قيد {name}",
                                f"protect:restore:{cid}:{record['user_id']}",
                            )
                        ]
                    )
            else:
                entries = list(
                    reversed(
                        [e for e in state.get("events", []) if e["chat_id"] == cid]
                    )
                )
                for index, event in enumerate(
                    entries[page * 10 : page * 10 + 10], page * 10 + 1
                ):
                    iid = event.get(
                        "incident_id", self.incident_id(cid, event["message_id"])
                    )
                    lines.append(
                        f"{index}. {self.saudi_time(event['at'])} · {human(event['status'])}"
                    )
                    if iid in state.get("incidents", {}):
                        rows.append(
                            [(f"تفاصيل المراجعة {index}", f"protect:view:{cid}:{iid}")]
                        )
                        if central:
                            rows.append(
                                [
                                    (
                                        f"تصحيح المراجعة {index} إلى سليمة",
                                        f"protect:correct:{iid}:safe",
                                    ),
                                    (
                                        "إعادة المراجعة كمخالفة",
                                        f"protect:correct:{iid}:violation",
                                    ),
                                ]
                            )
                if central and self.mode(cid) == "MONITOR":
                    rows.append(
                        [("اعتماد مراجعتي لنتائج المراقبة", f"protect:review:{cid}")]
                    )
            nav = []
            if page:
                nav.append(("◀️", f"protect:{action}:{cid}:{page - 1}"))
            if (page + 1) * 10 < len(entries):
                nav.append(("▶️", f"protect:{action}:{cid}:{page + 1}"))
            if nav:
                rows.append(nav)
            rows.append([("رجوع", f"protect:group:{cid}")])
            await self.h["_panel_replace"](
                query,
                "\n".join(lines) + ("" if entries else "\nلا سجلات"),
                reply_markup=self.markup(rows),
            )
            return
        elif action != "group":
            return
        rows = []
        if central:
            rows.append(
                [
                    ("⛔ إيقاف الحماية", f"protect:mode:{cid}:OFF"),
                    ("👁 المراقبة", f"protect:mode:{cid}:MONITOR"),
                ]
            )
            rows.append([("🛡️ الحماية النشطة", f"protect:mode:{cid}:ENFORCE")])
        rows.extend(
            [
                [
                    (
                        "تنظيف إشعارات النظام: "
                        + ("مفعّل" if self.cleanup_enabled(cid) else "متوقف"),
                        f"protect:cleanup:{cid}",
                    )
                ],
                [("سجل المخالفات", f"protect:log:{cid}")],
                [("الحسابات المقيدة", f"protect:accounts:{cid}")],
                [("التقارير والإحصائيات", f"report:admin:{cid}:0")],
                [("دليل الاستخدام", f"protect:help:{cid}")],
            ]
        )
        if central:
            rows.insert(3, [("قاعدة المعرفة والتعلم", "protect:knowledge:0")])
            rows.append([("قياسات الأداء", f"protect:metrics:{cid}")])
        rows.append([("↩️ العودة للقائمة الرئيسية", "protect:home")])
        explanation = {
            "OFF": "لا رصد أو تعلم أو تنفيذ جديد.",
            "MONITOR": "رصد ومراجعة دون عقوبة تلقائية؛ يسمح بتنفيذ قرار المشرف يدويًا.",
            "ENFORCE": "تنفيذ صامت للمطابقات المؤكدة مع مراجعة الحالات غير المؤكدة.",
        }
        await self.h["_panel_replace"](
            query,
            f"{adaptive.TITLE}\nالمجموعة: {self.group_title(cid)}\nالحالة: {self.mode_label(cid)}\n{explanation[self.mode(cid)]}",
            reply_markup=self.markup(rows),
        )

    async def submit(self, query, bot, uid, cid, sample):
        if self.mode(cid) == "OFF" or not await self.authorized(
            bot, uid, cid, group_only=True
        ):
            await query.message.reply_text(
                "الحماية متوقفة أو الصلاحية غير متاحة؛ لم يحفظ تعلم جديد."
            )
            return
        key = self.learn_exact(sample, cid, uid)
        temporary = {
            "id": "unresolved:" + sample["exact_fingerprint"][:20],
            "chat_id": cid,
            "proof": sample["source_fingerprint"],
            "sample": sample,
            "model": key,
        }
        learned = self.learn_context(temporary, "violation", uid)
        ok = await self.persist(bot, wait_remote=False)
        await query.message.reply_text(
            "سجلت البصمة المحددة محليًا دون تعميم أو عقوبة على مصدر غير مثبت؛ الحفظ البعيد ينتظر تأكيد النسخ."
            if ok and key and learned
            else "لم يتأكد حفظ التعلم؛ راجع الإدارة."
        )

    async def rule_control(self, query, context, uid, data):
        if not await self.central(context.bot, uid):
            return
        state = self.initialized()
        if data[1] == "rule":
            key, action = data[2:4]
            model = state["models"].get(key)
            if not model or action not in (
                "view",
                "approve",
                "disable",
                "delete",
                "undo",
            ):
                return
            if action == "view":
                page = max(0, int(data[4]) if len(data) > 4 else 0)
                text = model["text"].replace("http", "hxxp").replace("@", "＠")
                page = min(page, max(0, (len(text) - 1) // 2500))
                rows = [
                    [
                        ("اعتماد عام", f"protect:rule:{key}:approve"),
                        ("تعطيل", f"protect:rule:{key}:disable"),
                    ],
                    [
                        ("حذف منطقي", f"protect:rule:{key}:delete"),
                        ("تراجع", f"protect:rule:{key}:undo"),
                    ],
                ]
                affected = [
                    r
                    for r in state["restrictions"].values()
                    if r.get("model") == key and r.get("status") != "restored"
                ]
                audit = " · ".join(
                    f"{human(entry['action'])} بواسطة {self.actor_name(entry['by'])} في {self.saudi_time(entry['at'])}"
                    for entry in model.get("history", [])[-3:]
                )
                for record in affected[:10]:
                    rows.append(
                        [
                            (
                                f"رفع قيد {await self.member_name(context.bot, record['chat_id'], record['user_id'])} في {self.group_title(record['chat_id'])}",
                                f"protect:restore:{record['chat_id']}:{record['user_id']}",
                            )
                        ]
                    )
                if page:
                    rows.append([("◀️", f"protect:rule:{key}:view:{page - 1}")])
                if (page + 1) * 2500 < len(text):
                    rows.append([("▶️", f"protect:rule:{key}:view:{page + 1}")])
                rows.append([("رجوع", "protect:rules:0")])
                await self.h["_panel_replace"](
                    query,
                    f"مراجعة إدارية خاصة للنموذج\n<pre>{html.escape(text[page * 2500 : page * 2500 + 2500])}</pre>\nتعلم: {self.actor_name(model.get('reported_by'))} · اعتماد عام: {self.actor_name(model['approved_by']) if model.get('approved_by') else 'لم يعتمد بعد'}\n{html.escape(audit)}\nقيود مسجلة مرتبطة بالقاعدة: {len(affected)}. المرفقات بصمات فقط.",
                    reply_markup=self.markup(rows),
                    parse_mode="HTML",
                )
                return
            fields = (
                "enabled",
                "status",
                "scope",
                "chat_id",
                "approved_by",
                "blocked_learning",
            )
            before = {field: model.get(field) for field in fields}
            history = model.setdefault("history", [])
            previous = history[-1] if history else None
            if action == "undo":
                if previous is None:
                    return
                model.update(previous["before"])
            elif action == "approve":
                model.update(
                    enabled=True,
                    status="approved",
                    scope="global",
                    chat_id=0,
                    approved_by=uid,
                )
            else:
                model["enabled"] = False
                model["blocked_learning"] = True
                model["status"] = "deleted" if action == "delete" else "disabled"
            history.append(
                {"before": before, "action": action, "by": uid, "at": time.time()}
            )
            del history[:-20]
            # Rule changes invalidate queued punitive work, while preserving votes.
            self.generation += 1
            ok = await self.persist(context.bot)
            if not ok:
                model["enabled"] = False
                self.h["save_state"](sync=True)
            await query.message.reply_text(
                "حُفظ قرار القاعدة المشتركة."
                if ok
                else "لم يتأكد حفظ القرار؛ القاعدة معطلة احتياطياً."
            )
        models = list(state["models"].items())
        page = int(data[2]) if data[1] == "rules" and len(data) > 2 else 0
        page = max(0, min(page, max(0, (len(models) - 1) // 10)))
        rows, lines = [], []
        for key, model in models[page * 10 : page * 10 + 10]:
            status = model.get("status", "legacy_review_required")
            lines.append(
                f"نموذج {page * 10 + len(lines) + 1} · {human(status)} · بلاغات {len(model.get('submissions', []))}"
            )
            rows.append(
                [
                    (
                        f"مراجعة النموذج {page * 10 + len(lines)}",
                        f"protect:rule:{key}:view",
                    )
                ]
            )
        if page:
            rows.append([("◀️", f"protect:rules:{page - 1}")])
        if (page + 1) * 10 < len(models):
            rows.append([("▶️", f"protect:rules:{page + 1}")])
        rows.append([("رجوع", "protect:home")])
        await self.h["_panel_replace"](
            query,
            "قاعدة الحماية المشتركة — لا تنفيذ بالنماذج المنتظرة\n"
            + ("\n".join(lines) or "لا نماذج"),
            reply_markup=self.markup(rows),
        )

    async def member_name(self, bot, cid, uid):
        try:
            member = await bot.get_chat_member(cid, uid)
            user = getattr(member, "user", None)
            name = getattr(user, "full_name", None) or getattr(user, "first_name", None)
            if name:
                return str(name)[:80]
        except Exception:
            pass
        for incident in (self.state() or {}).get("incidents", {}).values():
            if incident["chat_id"] == cid and incident["user_id"] == uid:
                return incident.get("sender_name") or "العضو المعني"
        return "العضو المعني"

    async def knowledge_control(self, query, bot, uid, data):
        if not await self.central(bot, uid):
            return
        store = self.knowledge()
        levels = {
            "reference": "معرفة معتمدة إداريًا",
            "acquired": "معرفة مكتسبة",
            "pending": "تحتاج مراجعة الإدارة",
            "disabled": "معطلة أو مصححة",
        }
        if data[1] == "entry":
            key, action = data[2:4]
            entry = store["entries"].get(key)
            if not entry:
                return
            if action not in ("view", "approve", "disable", "delete", "undo"):
                return
            if action != "view":
                before = {name: entry.get(name) for name in ("enabled", "level")}
                history = entry.setdefault("history", [])
                model = (self.state() or {}).get("models", {}).get(entry.get("model"))
                model_before = (
                    {
                        name: model.get(name)
                        for name in ("enabled", "blocked_learning", "status")
                    }
                    if model
                    else None
                )
                if action == "undo":
                    if not history:
                        return
                    previous = history[-1]
                    entry.update(previous["before"])
                    if model and previous.get("model_before"):
                        model.update(previous["model_before"])
                elif action == "approve":
                    entry.update(enabled=True, level="reference")
                else:
                    entry.update(enabled=False, level="disabled")
                    if model and entry["polarity"] == "violation":
                        model.update(
                            enabled=False, blocked_learning=True, status="disabled"
                        )
                history.append(
                    {
                        "action": action,
                        "by": uid,
                        "actor_name": self.actor_name(uid),
                        "at": time.time(),
                        "before": before,
                        "model_before": model_before,
                    }
                )
                del history[:-20]
                store["revision"] += 1
                store["history"].append(
                    {"entry": key, "action": action, "by": uid, "at": time.time()}
                )
                del store["history"][:-200]
                self.generation += 1
                if not await self.persist(bot):
                    entry.update(enabled=False, level="disabled")
                    if model:
                        model["enabled"] = False
                    self.h["save_state"](sync=True)
                    await query.message.reply_text(
                        "لم يتأكد الحفظ البعيد؛ المعرفة معطلة احتياطيًا."
                    )
            source = (
                (self.state() or {})
                .get("incidents", {})
                .get(entry.get("source_incident"))
            )
            sample = self.incident_sample(source) if source else None
            excerpt = (sample or {}).get(
                "text", "النص الأصلي غير محفوظ؛ الخصائص المحددة موثقة في السجل الخاص."
            )
            excerpt = re.sub(r"https?://\S+", "[رابط في الأصل]", excerpt).replace(
                "@", "＠"
            )
            text = (
                f"{adaptive.TITLE}\nالمعرفة: {levels[entry['level']]}\n"
                f"القرار: {human(entry['polarity'])}\nالمصدر: {entry.get('actor_name') or self.actor_name(entry.get('actor_id'))}\n"
                f"المجموعة: {self.group_title(entry['chat_id'])}\nالتاريخ: {self.saudi_time(entry.get('at'))}\n"
                f"التصنيف: {adaptive.CATEGORIES.get(entry.get('category'), 'نمط محدد معتمد بشريًا')}\n"
                f"الخصائص السياقية: {len(entry['profile']['signals'])} · سجل التغييرات: {len(entry.get('history', []))}\n"
                + excerpt[:900]
                + "\nالتشابه يحسن المراجعة فقط؛ لا يحول الاعتماد المنفرد إلى عقوبة عامة."
            )
            rows = [
                [
                    ("اعتماد المعرفة للمراجعة", f"protect:entry:{key}:approve"),
                    ("تعطيل", f"protect:entry:{key}:disable"),
                ],
                [
                    ("حذف منطقي", f"protect:entry:{key}:delete"),
                    ("تراجع", f"protect:entry:{key}:undo"),
                ],
            ]
            if model := (self.state() or {}).get("models", {}).get(entry.get("model")):
                rows.append(
                    [
                        (
                            "البصمة المرتبطة والمتضررون",
                            f"protect:rule:{entry['model']}:view",
                        )
                    ]
                )
            rows.append([("رجوع", "protect:knowledge:0")])
            escaped = html.escape(text)
            if excerpt[:900]:
                escaped = escaped.replace(
                    html.escape(excerpt[:900]),
                    "<pre>" + html.escape(excerpt[:900]) + "</pre>",
                    1,
                )
            await self.h["_panel_replace"](
                query, escaped, reply_markup=self.markup(rows), parse_mode="HTML"
            )
            return
        entries = list(reversed(list(store["entries"].items())))
        page = max(
            0,
            min(int(data[2]) if len(data) > 2 else 0, max(0, (len(entries) - 1) // 10)),
        )
        rows, lines = (
            [],
            [
                adaptive.TITLE,
                "قاعدة المعرفة والتعلم — إدارة مركزية",
                "المعرفة المرجعية السياقية: " + "، ".join(adaptive.CATEGORIES.values()),
                "المرجع محلي بإصدار موثق؛ التصحيح الإداري للنماذج والبصمات من القوائم أدناه.",
            ],
        )
        for index, (key, entry) in enumerate(
            entries[page * 10 : page * 10 + 10], page * 10 + 1
        ):
            label = f"{index}. {human(entry['polarity'])} · {levels[entry['level']]}"
            lines.append(
                label
                + " · "
                + (entry.get("actor_name") or self.actor_name(entry.get("actor_id")))
            )
            rows.append([(label, f"protect:entry:{key}:view")])
        nav = []
        if page:
            nav.append(("◀️", f"protect:knowledge:{page - 1}"))
        if (page + 1) * 10 < len(entries):
            nav.append(("▶️", f"protect:knowledge:{page + 1}"))
        if nav:
            rows.append(nav)
        rows.extend(
            [
                [("إدارة البصمات والقواعد والمتضررين", "protect:rules:0")],
                [("رجوع", "protect:home")],
            ]
        )
        await self.h["_panel_replace"](
            query, "\n".join(lines), reply_markup=self.markup(rows)
        )

    async def private_input(self, update, context):
        uid = update.effective_user.id
        if update.effective_chat.type != "private" or uid in self.h["sessions"]:
            self.pending.pop(uid, None)
            return False
        message = update.effective_message
        if not getattr(message, "forward_origin", None):
            return False
        if self.h["_release_locked"]():
            await message.reply_text("الحالة مقفلة للتحويل الآمن؛ لم يُتخذ إجراء.")
            return True
        sample = content(message)
        source = self.resolve_forward(message, sample)
        if source is not None:
            if not await self.authorized(
                context.bot, uid, source["chat_id"], group_only=True
            ):
                return False
            incident = self.incident(
                source["chat_id"],
                source["user_id"],
                source["message_id"],
                sample,
                kind="manual",
                source=source,
            )
            if self.mode(source["chat_id"]) == "OFF":
                await message.reply_text("الحماية متوقفة؛ لم ينفذ إجراء أو تعلم جديد.")
                return True
            self.remember_actor(update.effective_user, source["chat_id"])
            fresh = await self.decide(context.bot, incident, "violation", uid)
            if not all(
                incident.get("results", {}).get(key) is True
                for key in ("delete", "restrict", "knowledge")
            ):
                await message.reply_text(self.outcome(incident, fresh))
            return True
        # No content/name-only guess. Learn the exact sample only within groups
        # where this reporter's current authority is proved, without a penalty.
        authorized_groups = [
            cid
            for cid, chat in self.h["known_chats"].items()
            if chat.get("type") in ("group", "supergroup")
            and await self.authorized(context.bot, uid, cid, group_only=True)
        ]
        allowed = [cid for cid in authorized_groups if self.mode(cid) != "OFF"]
        if not allowed:
            if not authorized_groups:
                return False
            await message.reply_text(
                "لا توجد مجموعة حماية مفعلة مخول لك إدارتها؛ لم ينفذ إجراء أو تعلم جديد."
            )
            return True
        learned = []
        for cid in allowed:
            key = self.learn_exact(sample, cid, uid)
            model = self.state()["models"].get(key) if key else None
            if (
                model
                and model.get("enabled")
                and not model.get("blocked_learning")
                and model.get("exact_chats", {}).get(str(cid), {}).get("enabled")
            ):
                learned.append(cid)
                temporary = {
                    "id": "unresolved:" + sample["exact_fingerprint"][:20],
                    "chat_id": cid,
                    "sample": sample,
                    "model": key,
                    "proof": sample["source_fingerprint"],
                }
                self.learn_context(temporary, "violation", uid)
        ok = await self.persist(context.bot, wait_remote=False)
        await message.reply_text(
            (
                "سُجلت البصمة محليًا؛ الحفظ البعيد ينتظر تأكيد النسخ. "
                if ok and learned
                else "لم يتأكد تفعيل التعلم؛ راجع الإدارة. "
            )
            + "تعذر تحديد الرسالة الأصلية أو مرسلها بصورة موثوقة؛ لم تُحذف ولم يُقيد أحد. عند الحاجة رد على الأصل بـ /x داخل مجموعته؛ يخضع الإجراء لوضع الحماية الحالي."
        )
        return True

    async def training_targets(self, message, bot, uid, pending, page=0):
        allowed = [
            cid
            for cid, chat in list(self.h["known_chats"].items())
            if chat.get("type") in ("group", "supergroup")
            and await self.authorized(bot, uid, cid)
        ]
        if not allowed:
            self.pending.pop(uid, None)
            return False
        page = max(0, min(page, (len(allowed) - 1) // 10))
        rows = [
            [
                (
                    self.group_title(cid)[:42],
                    f"protect:train_target:{cid}:{pending['token']}",
                )
            ]
            for cid in allowed[page * 10 : page * 10 + 10]
        ]
        if page:
            rows.append([("◀️", f"protect:targets:{page - 1}")])
        if (page + 1) * 10 < len(allowed):
            rows.append([("▶️", f"protect:targets:{page + 1}")])
        rows.append([("إلغاء", "protect:discard")])
        await message.reply_text(
            "اختر المجموعة التي يعتمد لها النموذج. لا حفظ قبل التأكيد.",
            reply_markup=self.markup(rows),
        )
        return True

    async def confirm_sample(self, message, pending):
        cid, sample = pending["chat_id"], pending["sample"]
        await message.reply_text(
            "إرسال النموذج للاعتماد المركزي؟ لن يصبح قاعدة قبل اعتماد المخولين، ولا عقوبة على صاحبه الأصلي. المرفقات بصمات فقط؛ لا OCR أو فحص للملف.\n"
            + sample["text"][:500],
            reply_markup=self.markup(
                [
                    [
                        ("إرسال للمراجعة", f"protect:approve:{cid}:{pending['token']}"),
                        ("إلغاء", f"protect:cancel:{cid}"),
                    ]
                ]
            ),
        )
