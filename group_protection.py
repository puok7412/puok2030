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
    "OFF": "متوقفة — OFF",
    "MONITOR": "مراقبة فقط — MONITOR",
    "ENFORCE": "حماية نشطة — ENFORCE",
}
HUMAN_LABELS = {
    "safe": "سليمة",
    "suspect": "تحتاج مراجعة",
    "confirmed": "مخالفة مؤكدة",
    "violation": "مخالفة",
    "review_only": "بانتظار مراجعة المشرف",
    "monitor_no_action": "سُجلت وحُفظ التعلم دون حذف أو تقييد",
    "off_no_action": "حُفظ التعلم والحماية متوقفة دون إجراء",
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


def classify(sample, models, chat_id, repeated=False):
    flags = indicators(sample["text"])
    if "warning" in flags:
        return Verdict("safe", "warning/quotation context")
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
            if substantial_exact and "cars" not in flags:
                return Verdict("confirmed", "moderator-learned exact fingerprint", key)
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
        if exact and substantial and corroborated and "cars" not in flags:
            if not model.get("attachments") or media:
                return Verdict(
                    "confirmed", "approved exact example + independent context", key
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
        self.notice_lock = asyncio.Lock()
        self.notice_next_at = 0.0
        self.sources = OrderedDict()  # Routing metadata only, no normal chat text.
        self.decision_locks = {}
        self.review_dirty = set()
        self.review_worker = None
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
        if len(value["models"]) > MAX_MODELS:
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

    def group_title(self, cid):
        return self.h["known_chats"].get(cid, {}).get("title") or "المجموعة المعنية"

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

    async def authorized(self, bot, uid, cid=None):
        if self.h["_is_bot_owner"](uid):
            return True
        if cid is None or cid not in self.h["known_chats"]:
            return False
        try:
            member = await bot.get_chat_member(cid, uid)
            return member.status in ("creator", "administrator")
        except Exception:
            return False

    async def persist(self, bot):
        if not self.h["save_state"](sync=True):
            self.h["logger"].warning("protection_checkpoint result=local_failed")
            return False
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
        iid = self.incident_id(cid, mid)
        current = records.get(iid)
        if current and current.get("decision"):
            return current
        proof = sample.get("source_fingerprint", sample["fingerprint"])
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
        iid, cid = incident["id"], incident["chat_id"]
        lock = self.decision_locks.setdefault(iid, asyncio.Lock())
        if lock.locked() or incident.get("decision"):
            return False
        async with lock:
            if incident.get("decision") or self.h["_release_locked"]():
                return False
            if (
                actor
                and not await self.authorized(bot, actor, cid)
                and not (
                    incident.get("central_actor") and await self.central(bot, actor)
                )
            ):
                return False
            # No await between the final duplicate check and durable claim.
            if incident.get("decision"):
                return False
            if (
                decision == "violation"
                and verdict is None
                and self.incident_sample(incident) is None
            ):
                incident["status"] = "source_capture_required"
                return False
            incident.update(
                decision=decision,
                actor_id=actor,
                decided_at=time.time(),
                status="processing",
                claim_generation=self.generation,
                mode_at_decision=self.mode(cid),
            )
            if not await self.persist(bot):
                incident["status"] = "decision_checkpoint_failed_no_action"
                return True
            if decision == "safe":
                incident["status"] = "safe_no_action"
            else:
                model_key = (
                    verdict.model
                    if verdict
                    else self.learn_exact(self.incident_sample(incident), cid, actor)
                    if self.incident_sample(incident)
                    else None
                )
                incident["model"] = model_key
                if model_key is None:
                    incident["status"] = "model_capacity_no_action"
                elif not await self.persist(bot):
                    incident["status"] = "learning_checkpoint_failed_no_action"
                elif self.generation != incident["claim_generation"] or incident.get(
                    "cancelled"
                ):
                    incident["status"] = "cancelled_no_action"
                elif (
                    incident["mode_at_decision"] != "ENFORCE"
                    or self.mode(cid) != "ENFORCE"
                ):
                    incident["status"] = (
                        f"{incident['mode_at_decision'].lower()}_no_action"
                    )
                else:
                    verdict = verdict or Verdict(
                        "confirmed", "authorized moderator report", model_key
                    )
                    try:
                        await self.enforce_incident(
                            bot, incident, verdict, incident["claim_generation"]
                        )
                    except Exception:
                        incident["status"] = "action_uncertain"
            if decision == "safe":
                # SAFE creates no new notification, only closes existing reviews.
                for event in self.state()["events"]:
                    if (
                        event["chat_id"] == cid
                        and event["message_id"] == incident["message_id"]
                    ):
                        event.update(
                            status=incident["status"], level="safe", notice_closed=True
                        )
            else:
                self.event(
                    cid,
                    incident["user_id"],
                    incident["message_id"],
                    verdict
                    or Verdict(
                        "confirmed", "manual report", incident.get("model") or ""
                    ),
                    incident["status"],
                    notify=incident["kind"] != "manual",
                )
            if incident["kind"] == "manual" and incident["status"] not in (
                "action_uncertain",
                "missing_bot_rights",
                "restricted_delete_unconfirmed",
            ):
                for event in self.state()["events"]:
                    if (
                        event["chat_id"] == cid
                        and event["message_id"] == incident["message_id"]
                    ):
                        event["notice_closed"] = True
            if incident["kind"] == "manual" and incident["status"] in (
                "action_uncertain",
                "missing_bot_rights",
                "restricted_delete_unconfirmed",
            ):
                for event in self.state()["events"]:
                    if (
                        event["chat_id"] == cid
                        and event["message_id"] == incident["message_id"]
                    ):
                        event["notice_closed"] = False
                self.arm_notice(cid)
            self.compact_samples()
            await self.persist(bot)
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
            "off_no_action": "حُفظ التعلم؛ الحماية متوقفة، لم يتم حذف الرسالة أو تقييد العضو.",
            "monitor_no_action": "تم تسجيل مخالفة وحفظ التعلم منها؛ الحالة: المراقبة فقط. لم يتم حذف الرسالة أو تقييد العضو.",
        }
        corrections = incident.get("corrections", [])
        corrected = (
            f" · تصحيح إداري: {human(incident.get('corrected_decision'))} بواسطة {self.actor_name(corrections[-1]['actor_id'])} · {human(incident.get('correction_status'))}"
            if corrections
            else ""
        )
        return (
            f"{prefix}🛡️ نتيجة البلاغ\nالمجموعة: {self.group_title(incident.get('chat_id'))}\nالقرار: {human(incident.get('decision', 'pending'))} · المشرف: {self.actor_name(incident.get('actor_id'))}\n"
            + descriptions.get(status, f"لم يُؤكد اكتمال الإجراء؛ {human(status)}.")
            + corrected
        )

    def review_message(self, ids):
        rows, lines = [], []
        for iid in ids:
            request = self.state().get("incidents", {}).get(iid)
            if not request:
                continue
            cid, mid = request["chat_id"], request["message_id"]
            source_link = (
                f"https://t.me/c/{str(cid)[4:]}/{mid}"
                if str(cid).startswith("-100")
                else "الأصل عبر الرد داخل المجموعة"
            )
            lines.append(f"المجموعة: {self.group_title(cid)} · {source_link}")
            if request.get("decision"):
                lines.append(self.outcome(request, False))
            else:
                token = request["proof"][:10]
                rows.append(
                    [
                        ("رسالة سليمة", f"protect:decision:{iid}:safe:{token}"),
                        ("اعتماد مخالفة", f"protect:decision:{iid}:violation:{token}"),
                    ]
                )
        return "مراجعة حماية خاصة — يبقى الأصل دون حذف عند الاشتباه\n" + "\n".join(
            lines
        ), self.markup(rows) if rows else None

    async def refresh_reviews(self, bot, incident):
        async with self.notice_lock:
            for uid, record in list(incident.get("notices", {}).items()):
                try:
                    if not await self.authorized(bot, int(uid), incident["chat_id"]):
                        continue
                    text, keyboard = self.review_message(record["ids"])
                    await asyncio.sleep(max(0, self.notice_next_at - time.monotonic()))
                    await bot.edit_message_text(
                        chat_id=int(uid),
                        message_id=record["message_id"],
                        text=text,
                        reply_markup=keyboard,
                        disable_web_page_preview=True,
                    )
                    self.notice_next_at = time.monotonic() + 1.1
                except Exception as exc:
                    from telegram.error import RetryAfter

                    if isinstance(exc, RetryAfter):
                        seconds = (
                            exc.retry_after.total_seconds()
                            if hasattr(exc.retry_after, "total_seconds")
                            else float(exc.retry_after)
                        )
                        self.notice_next_at = time.monotonic() + max(seconds, 1.1)
                    # Old callbacks remain server-side closed even if editing fails.
                    pass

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
        actor, chat, message = (
            update.effective_user,
            update.effective_chat,
            update.effective_message,
        )
        if (
            not actor
            or chat.type not in ("group", "supergroup")
            or actor.id in self.h["sessions"]
            or self.h["_release_locked"]()
        ):
            return
        if not await self.authorized(context.bot, actor.id, chat.id):
            return
        self.remember_actor(actor, chat.id)
        target = getattr(message, "reply_to_message", None)
        if not target or (
            getattr(getattr(target, "chat", None), "id", chat.id) != chat.id
        ):
            return
        sender = getattr(target, "sender_chat", None)
        user = getattr(target, "from_user", None)
        if not sender and not user:
            return
        sample = content(target)
        self.remember_source(target, chat.id, user, sender, sample)
        source = self.sources.get(f"{chat.id}:{target.message_id}")
        if source is None:
            return
        request = self.incident(
            chat.id,
            source["user_id"],
            target.message_id,
            sample,
            kind="manual",
            source=source,
        )
        fresh = await self.decide(context.bot, request, "violation", actor.id)
        is_x = ((getattr(message, "text", "") or "").split() or [""])[0].split("@", 1)[
            0
        ].lower() == "/x"
        if (
            is_x
            and fresh
            and request.get("status")
            in ("restricted_deleted", "deleted_existing_restriction")
        ):
            notice = None
            try:

                async def guard():
                    return bool(
                        self.mode(chat.id) == "ENFORCE"
                        and not self.h["_release_locked"]()
                        and not request.get("cancelled")
                        and request.get("claim_generation") == self.generation
                        and await self.authorized(context.bot, actor.id, chat.id)
                    )

                async def send_notice(**kwargs):
                    nonlocal notice
                    notice = await context.bot.send_message(**kwargs)
                    return bool(notice and notice.message_id)

                async with self.lock:
                    queue = context.application.job_queue
                    if queue is None or not await self.api(
                        context.bot.delete_message,
                        guard,
                        chat_id=chat.id,
                        message_id=message.message_id,
                    ):
                        raise RuntimeError("Command cleanup not confirmed")
                    # The durable decision already prevents replay after restart.
                    # Claim the notification before awaiting Telegram; timeout is
                    # never permission to send another identical confirmation.
                    request["x_confirmation"] = "attempted"
                    self.h["save_state"](sync=True)
                    if not await self.api(
                        send_notice,
                        guard,
                        chat_id=chat.id,
                        text="🛡️ <b>تم رصد المخالفة والتعامل معها بنجاح.</b>\n\nشكرا لمساهمتك في حماية المجموعة.",
                        parse_mode="HTML",
                        disable_notification=True,
                    ):
                        raise RuntimeError("Confirmation not sent")
                    queue.run_once(
                        self.delete_x_confirmation,
                        when=5,
                        data={
                            "chat_id": chat.id,
                            "message_id": notice.message_id,
                            "actor_id": actor.id,
                            "attempt": 0,
                        },
                        name=f"protection_x_confirmation_{chat.id}_{notice.message_id}",
                    )
                    request["x_confirmation"] = "sent"
                    self.h["save_state"](sync=True)
                return  # Successful /x has no additional private confirmation.
            except Exception:
                if notice is not None:
                    try:
                        await context.bot.delete_message(
                            chat_id=chat.id, message_id=notice.message_id
                        )
                    except Exception:
                        pass
                try:
                    await context.bot.send_message(
                        chat_id=actor.id,
                        text=self.outcome(request, fresh)
                        + "\nتعذر تأكيد إكمال حذف الأمر أو إرسال التأكيد المؤقت وجدولة حذفه. لم تُكرر المعالجة.",
                    )
                except Exception:
                    pass
                return
        # Explicit command housekeeping only in execution mode, never an OFF/
        # MONITOR side effect. The violation itself still uses the sole executor.
        if not is_x and self.mode(chat.id) == "ENFORCE":
            try:

                async def command_guard():
                    return self.mode(chat.id) == "ENFORCE" and await self.authorized(
                        context.bot, actor.id, chat.id
                    )

                async with self.lock:
                    await self.api(
                        context.bot.delete_message,
                        command_guard,
                        chat_id=chat.id,
                        message_id=message.message_id,
                    )
            except Exception:
                pass
        try:
            await context.bot.send_message(
                chat_id=actor.id, text=self.outcome(request, fresh)
            )
        except Exception:
            pass

    async def delete_x_confirmation(self, context):
        """One short-lived UI cleanup job; it never executes moderation."""
        data = context.job.data
        try:
            if (
                await context.bot.delete_message(
                    chat_id=data["chat_id"], message_id=data["message_id"]
                )
                is not True
            ):
                raise RuntimeError("Confirmation deletion not acknowledged")
            return
        except self.h["RetryAfter"] as exc:
            if not data["attempt"]:
                delay = exc.retry_after
                delay = (
                    delay.total_seconds()
                    if hasattr(delay, "total_seconds")
                    else float(delay)
                )
                context.application.job_queue.run_once(
                    self.delete_x_confirmation,
                    when=max(0.1, delay),
                    data={**data, "attempt": 1},
                    name=context.job.name,
                )
                return
        except Exception:
            pass
        try:
            await context.bot.send_message(
                chat_id=data["actor_id"],
                text="تعذر تأكيد حذف رسالة التأكيد المؤقتة؛ لم تُكرر معالجة المخالفة.",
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
        self.trace("decision", cid, mid, level=verdict.level, status=status)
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
                if e["chat_id"] == cid and e["message_id"] == mid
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
            self.h["save_state"]()
            return
        state["events"].append(
            {
                "at": time.time(),
                "chat_id": cid,
                "user_id": uid,
                "message_id": mid,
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
        if queue is not None and not queue.get_jobs_by_name(f"protection_notice_{cid}"):
            queue.run_once(
                self.notify_job,
                when=30,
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
        """One digest with two choices per pending review, group admins only."""
        cid = context.job.data["chat_id"]
        async with self.notice_lock:
            state = self.state()
            if not state:
                return
            events = [
                e
                for e in state["events"]
                if e["chat_id"] == cid and not e.get("notice_closed")
            ]
            if not events:
                return
            try:
                admins = await context.bot.get_chat_administrators(cid)
            except Exception:
                self.trace("notification", cid, result="admin_lookup_failed")
                return
            self.trace(
                "notification",
                cid,
                result="recipients_resolved",
                recipients=len(admins),
            )
            for uid in sorted(
                {m.user.id for m in admins if m.user and not m.user.is_bot}
            ):
                batch = [
                    e for e in events if str(uid) not in e.get("notice_attempts", {})
                ]
                if not batch:
                    continue
                try:
                    if (await context.bot.get_chat_member(cid, uid)).status not in (
                        "creator",
                        "administrator",
                    ):
                        continue
                    review_ids = []
                    for event in batch:
                        iid = self.incident_id(cid, event["message_id"])
                        incident = state.get("incidents", {}).get(iid)
                        if (
                            incident
                            and not incident.get("decision")
                            and len(review_ids) < 5
                        ):
                            review_ids.append(iid)
                        event.setdefault("notice_attempts", {})[str(uid)] = "pending"
                    if not await self.persist(context.bot):
                        continue
                    if review_ids:
                        text, keyboard = self.review_message(review_ids)
                        text += f"\n{self.group_title(cid)}: {len(batch)} حدث في الملخص؛ الحالة: {self.mode_label(cid)}. بقية التفاصيل في سجل المجموعة."
                    else:
                        text = f"🛡️ ملخص حماية المجموعة: {self.group_title(cid)}\nالحالة: {self.mode_label(cid)}\n{len(batch)} حدث؛ حالات التنفيذ والفشل في السجل الخاص."
                        keyboard = self.markup(
                            [[("سجل المجموعة", f"protect:log:{cid}")]]
                        )
                    for attempt in range(2):
                        await asyncio.sleep(
                            max(0, self.notice_next_at - time.monotonic())
                        )
                        if (await context.bot.get_chat_member(cid, uid)).status not in (
                            "creator",
                            "administrator",
                        ):
                            break
                        try:
                            sent = await context.bot.send_message(
                                chat_id=uid,
                                text=text,
                                reply_markup=keyboard,
                                disable_web_page_preview=True,
                            )
                            self.trace("notification", cid, result="sent")
                            for event in batch:
                                event["notice_attempts"][str(uid)] = "sent"
                            for iid in review_ids:
                                state["incidents"][iid].setdefault("notices", {})[
                                    str(uid)
                                ] = {"message_id": sent.message_id, "ids": review_ids}
                            self.notice_next_at = time.monotonic() + 1.1
                            break
                        except Exception as exc:
                            from telegram.error import RetryAfter

                            if isinstance(exc, RetryAfter) and not attempt:
                                seconds = (
                                    exc.retry_after.total_seconds()
                                    if hasattr(exc.retry_after, "total_seconds")
                                    else float(exc.retry_after)
                                )
                                self.notice_next_at = time.monotonic() + max(
                                    seconds, 1.1
                                )
                                continue
                            for event in batch:
                                event["notice_attempts"][str(uid)] = (
                                    "failed_or_uncertain"
                                )
                            self.trace(
                                "notification",
                                cid,
                                result="failed_or_uncertain",
                                error=api_failure(exc),
                            )
                            break
                except Exception:
                    pass
            for event in events:
                event["notice_closed"] = True
            await self.persist(context.bot)

    async def intake(self, update, context):
        """Nonblocking handler in its own handler group; publishing never stops."""
        try:
            message, user, chat = (
                update.effective_message,
                update.effective_user,
                update.effective_chat,
            )
            if message and chat:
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
        while not self.queue.empty():
            item = self.queue.get_nowait()
            try:
                await self.process(bot, *item)
            except Exception as exc:
                self.h["logger"].warning(
                    "protection_analysis_failed_open error=%s", type(exc).__name__
                )
            finally:
                self.queue.task_done()
            await asyncio.sleep(0)

    async def eligible(self, bot, cid, uid, generation):
        if (
            generation != self.generation
            or self.mode(cid) != "ENFORCE"
            or self.h["_release_locked"]()
        ):
            return None
        member = await bot.get_chat_member(cid, uid)
        if member.status not in ("member", "restricted") or self.h["_is_bot_owner"](
            uid
        ):
            return None
        return member

    async def api(self, method, guard, **kwargs):
        from telegram.error import RetryAfter

        for attempt in range(2):
            await asyncio.sleep(max(0, self.next_api_at - time.monotonic()))
            if not await guard():
                return False
            try:
                result = await method(**kwargs)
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
        if (
            generation != self.generation
            or self.mode(cid) == "OFF"
            or self.h["_release_locked"]()
            or time.monotonic() - received > 90
        ):
            return
        state = self.state()
        fpkey = (cid, sample["fingerprint"])
        repeated = time.monotonic() - self.fingerprints.get(fpkey, float("-inf")) < 3600
        self.fingerprints[fpkey] = time.monotonic()
        while len(self.fingerprints) > 2048:
            self.fingerprints.popitem(last=False)
        rules = {
            key: value
            for key, value in state["models"].items()
            if (value.get("scope") == "global" and value.get("status") == "approved")
            or value.get("exact_chats")
        }
        verdict = await asyncio.to_thread(classify, sample, rules, cid, repeated)
        self.trace(
            "classification",
            cid,
            mid,
            level=verdict.level,
            reason="advertising_or_model_context"
            if verdict.level != "safe"
            else "no_actionable_context",
        )
        if verdict.level == "safe":
            return
        if sample.get("sender_kind") == "bot" and uid == (await bot.get_me()).id:
            return
        if sample.get("sender_kind") != "channel":
            member = await bot.get_chat_member(cid, uid)
            if member.status not in ("member", "restricted"):
                self.trace(
                    "decision",
                    cid,
                    mid,
                    result="sender_exempt",
                    membership=member.status,
                )
                return
        incident = self.incident(cid, uid, mid, sample, kind="automatic")
        if incident.get("decision"):
            return
        if verdict.level != "confirmed":
            self.event(cid, uid, mid, verdict, "review_only")
            await self.persist(bot)
            return
        await self.decide(bot, incident, "violation", 0, verdict=verdict)

    async def enforce_incident(self, bot, incident, verdict, generation):
        cid, uid, mid = incident["chat_id"], incident["user_id"], incident["message_id"]
        if not uid or incident.get("sender_kind") == "channel":
            incident["status"] = "sender_identity_unavailable"
            return
        if (
            incident.get("source")
            and incident["source"].get("generation") != self.generation
        ):
            incident["status"] = "stale_source_no_action"
            return
        async with self.lock:
            key = f"{cid}:{uid}"
            state = self.state()
            if (
                key in state["restrictions"]
                and state["restrictions"][key].get("status") != "restored"
            ):
                record = state["restrictions"][key]

                async def known_restriction():
                    member = await self.eligible(bot, cid, uid, generation)
                    if (
                        member is None
                        or record.get("external_change")
                        or incident.get("cancelled")
                    ):
                        return False
                    until = getattr(member, "until_date", 0)
                    until = until.timestamp() if hasattr(until, "timestamp") else until
                    current_source = self.sources.get(f"{cid}:{mid}")
                    actor_ok = not incident.get("actor_id") or await self.authorized(
                        bot, incident["actor_id"], cid
                    )
                    return bool(
                        actor_ok
                        and (
                            not current_source
                            or current_source["proof"] == incident["proof"]
                        )
                        and member.status == "restricted"
                        and not until
                        and all(
                            getattr(member, name, None) is False for name in PERMISSIONS
                        )
                    )

                if (
                    record["status"]
                    in (
                        "restricted",
                        "restricted_deleted",
                        "restricted_delete_unconfirmed",
                    )
                    and await known_restriction()
                ):
                    deleted = await self.api(
                        bot.delete_message,
                        known_restriction,
                        chat_id=cid,
                        message_id=mid,
                    )
                    incident["status"] = (
                        "deleted_existing_restriction"
                        if deleted
                        else "existing_restriction_delete_unconfirmed"
                    )
                else:
                    incident["status"] = "existing_restriction_no_repeat"
                return
            current_source = self.sources.get(f"{cid}:{mid}")
            if current_source and current_source["proof"] != incident["proof"]:
                incident["status"] = "source_changed_no_action"
                return
            member = await self.eligible(bot, cid, uid, generation)
            if member is None:
                incident["status"] = "mode_changed_or_member_exempt"
                return
            chat = await bot.get_chat(cid)
            me = await bot.get_me()
            rights = await bot.get_chat_member(cid, me.id)
            if (
                rights.status != "administrator"
                or not getattr(rights, "can_delete_messages", False)
                or not getattr(rights, "can_restrict_members", False)
            ):
                incident["status"] = "missing_bot_rights"
                self.event(
                    cid,
                    uid,
                    mid,
                    verdict,
                    incident["status"],
                    notify=incident["kind"] != "manual",
                )
                return
            source = (
                member
                if member.status == "restricted"
                else getattr(chat, "permissions", None)
            )
            previous = {name: getattr(source, name, None) for name in PERMISSIONS}
            if any(type(value) is not bool for value in previous.values()):
                incident["status"] = "previous_permissions_unavailable"
                self.event(
                    cid,
                    uid,
                    mid,
                    verdict,
                    incident["status"],
                    notify=incident["kind"] != "manual",
                )
                return
            until = (
                getattr(member, "until_date", None)
                if member.status == "restricted"
                else None
            )
            record = {
                "chat_id": cid,
                "user_id": uid,
                "message_id": mid,
                "previous": previous,
                "previous_until": until.timestamp()
                if hasattr(until, "timestamp")
                else until,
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
            if not await self.persist(bot):
                incident["status"] = "checkpoint_failed"
                record["status"] = "checkpoint_failed"
                self.h["save_state"]()
                return
            from telegram import ChatPermissions

            async def guard():
                current = self.state()
                model = current["models"].get(verdict.model) if current else None
                source = self.sources.get(f"{cid}:{mid}")
                return bool(
                    model
                    and model.get("enabled")
                    and (not source or source["proof"] == incident["proof"])
                    and (
                        not incident.get("actor_id")
                        or await self.authorized(bot, incident["actor_id"], cid)
                        or (
                            incident.get("central_actor")
                            and await self.central(bot, incident["actor_id"])
                        )
                    )
                    and not incident.get("cancelled")
                    and await self.eligible(bot, cid, uid, generation)
                )

            try:
                success = await self.api(
                    bot.restrict_chat_member,
                    guard,
                    chat_id=cid,
                    user_id=uid,
                    permissions=ChatPermissions(**dict.fromkeys(PERMISSIONS, False)),
                    use_independent_chat_permissions=True,
                    until_date=0,
                )
                if not success:
                    record["status"] = "not_confirmed"
                    return
                record["status"] = "restricted"
                record["restriction_confirmed"] = True
                self.h["save_state"](sync=True)
                deleted = await self.api(
                    bot.delete_message, guard, chat_id=cid, message_id=mid
                )
                record["status"] = (
                    "restricted_deleted" if deleted else "restricted_delete_unconfirmed"
                )
            except Exception:
                # Never retry an ambiguous timeout or escalate to ban/kick.
                record["status"] = "action_uncertain"
            finally:
                incident["status"] = record["status"]
                self.event(
                    cid,
                    uid,
                    mid,
                    verdict,
                    record["status"],
                    notify=incident["kind"] != "manual",
                )
                await self.persist(bot)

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
            .get(self.incident_id(cid, event["message_id"]))
        )
        stamp = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(event["at"]))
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
            text="🛡️ حماية المجموعات — الوضع الافتراضي متوقفة — OFF. لا تنفيذ دون اعتماد ومراجعة.",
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
            rows.insert(
                1, [("قاعدة الحماية المشتركة — المعتمدة والمنتظرة", "protect:rules:0")]
            )
            rows.append([("رجوع", "panel:back")])
        return self.markup(rows)

    async def callback(self, update, context):
        query = update.callback_query
        uid, data = query.from_user.id, query.data.split(":")
        if query.message.chat_id != uid or self.h["_release_locked"]():
            await query.answer("غير متاح هنا", show_alert=True)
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
        if action == "decision":
            incident = (
                self.state().get("incidents", {}).get(data[2]) if self.state() else None
            )
            if not incident or len(data) != 5 or data[4] != incident["proof"][:10]:
                await query.message.reply_text(
                    "الطلب غير متاح أو تغير محتواه؛ لم يُتخذ إجراء."
                )
                return
            if not await self.authorized(context.bot, uid, incident["chat_id"]):
                return
            self.remember_actor(query.from_user, incident["chat_id"])
            decision = data[3]
            if decision not in ("safe", "violation"):
                return
            fresh = await self.decide(context.bot, incident, decision, uid)
            await query.message.reply_text(self.outcome(incident, fresh))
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
                "الحماية متوقفة — OFF؛ القيود السابقة باقية."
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
                    "🛡️ حماية المجموعات",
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
                    "فعّل مراقبة فقط — MONITOR أولاً، ثم افتح السجل واعتمد مراجعته قبل الحماية النشطة — ENFORCE."
                )
                return
            group["mode"] = mode
            if mode == "MONITOR":
                group["monitor_reviewed"] = False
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
                "حوّل نموذج المخالفة الآن. لن يُحفظ أو يُعاقب أحد قبل تأكيد الاعتماد.",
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
                "حوّل الرسالة المخالفة مباشرة في الخاص خارج جلسة النشر. عند تعذر ربط الأصل استخدم /x بالرد عليه. لا حذف أو تقييد عند توقف الحماية أو في وضع المراقبة فقط."
            )
            return
        elif action == "log":
            state = self.state()
            events = [
                event
                for event in (state["events"] if state else [])
                if event["chat_id"] == cid
            ]
            page = max(0, int(data[3]) if len(data) > 3 else 0)
            rows = []
            restrictions = [
                r
                for r in (state["restrictions"].values() if state else [])
                if r["chat_id"] == cid and r["status"] != "restored"
            ]
            for record in restrictions[page * 10 : page * 10 + 10]:
                if record["chat_id"] == cid:
                    rows.append(
                        [
                            (
                                f"رفع قيد العضو {record['user_id']} — سجل خاص",
                                f"protect:restore:{cid}:{record['user_id']}",
                            )
                        ]
                    )
            page = max(0, int(data[3]) if len(data) > 3 else 0)
            entries = list(reversed(events))
            text = "السجل الخاص\n" + (
                "\n".join(
                    self.log_line(e, cid) for e in entries[page * 10 : page * 10 + 10]
                )
                or "لا أحداث"
            )
            for entry in entries[page * 10 : page * 10 + 10]:
                request = state.get("incidents", {}).get(
                    self.incident_id(cid, entry["message_id"])
                )
                if request and not request.get("decision"):
                    token = request["proof"][:10]
                    rows.append(
                        [
                            (
                                "رسالة سليمة",
                                f"protect:decision:{request['id']}:safe:{token}",
                            ),
                            (
                                "اعتماد مخالفة",
                                f"protect:decision:{request['id']}:violation:{token}",
                            ),
                        ]
                    )
            if central:
                for entry in entries[page * 10 : page * 10 + 10]:
                    iid = self.incident_id(cid, entry["message_id"])
                    if iid in state.get("incidents", {}):
                        rows.append(
                            [
                                ("تصحيح إلى سليمة", f"protect:correct:{iid}:safe"),
                                (
                                    "تصحيح إلى مخالفة",
                                    f"protect:correct:{iid}:violation",
                                ),
                            ]
                        )
            # Restriction actions are paginated separately by the same page.
            if page:
                rows.append([("◀️", f"protect:log:{cid}:{page - 1}")])
            if (page + 1) * 10 < max(
                len(entries),
                len(
                    [
                        r
                        for r in (state["restrictions"].values() if state else [])
                        if r["chat_id"] == cid and r["status"] != "restored"
                    ]
                ),
            ):
                rows.append([("▶️", f"protect:log:{cid}:{page + 1}")])
            if central and self.mode(cid) == "MONITOR":
                rows.append(
                    [("اعتماد مراجعتي لنتائج المراقبة فقط", f"protect:review:{cid}")]
                )
            rows.append([("رجوع", f"protect:group:{cid}")])
            await self.h["_panel_replace"](query, text, reply_markup=self.markup(rows))
            return
        elif action != "group":
            return
        rows = [
            [
                (
                    "تنظيف إشعارات النظام: "
                    + ("مفعّل" if self.cleanup_enabled(cid) else "متوقف"),
                    f"protect:cleanup:{cid}",
                )
            ],
            [("طريقة الإبلاغ بإجراء واحد", f"protect:help:{cid}")],
            [("السجل ورفع القيود", f"protect:log:{cid}")],
            [("رجوع", "protect:home")],
        ]
        if central:
            rows.insert(
                0,
                [
                    (MODE_LABELS[mode], f"protect:mode:{cid}:{mode}")
                    for mode in ("OFF", "MONITOR", "ENFORCE")
                ],
            )
        await self.h["_panel_replace"](
            query,
            f"حماية المجموعة: {self.group_title(cid)}\nالحالة الفعلية: {self.mode_label(cid)}\nالحماية النشطة تتطلب مراجعة نتائج المراقبة فقط؛ إعادة التشغيل تعطل التنفيذ حتى تفعيله يدويًا.",
            reply_markup=self.markup(rows),
        )

    async def submit(self, query, bot, uid, cid, sample):
        if not await self.authorized(bot, uid, cid):
            return
        key = self.learn_exact(sample, cid, uid)
        ok = await self.persist(bot)
        await query.message.reply_text(
            "حُفظت البصمة المحددة دون تعميم القاعدة؛ لا إجراء على هوية أصل غير مثبتة."
            if ok and key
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
                    f"{human(entry['action'])} بواسطة {self.actor_name(entry['by'])} في {time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime(entry['at']))}"
                    for entry in model.get("history", [])[-3:]
                )
                for record in affected[:10]:
                    rows.append(
                        [
                            (
                                f"رفع قيد العضو {record['user_id']} في {self.group_title(record['chat_id'])}",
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
            if not await self.authorized(context.bot, uid, source["chat_id"]):
                return False
            incident = self.incident(
                source["chat_id"],
                source["user_id"],
                source["message_id"],
                sample,
                kind="manual",
                source=source,
            )
            fresh = await self.decide(context.bot, incident, "violation", uid)
            await message.reply_text(self.outcome(incident, fresh))
            return True
        # No content/name-only guess. Learn the exact sample only within groups
        # where this reporter's current authority is proved, without a penalty.
        allowed = [
            cid
            for cid, chat in self.h["known_chats"].items()
            if chat.get("type") in ("group", "supergroup")
            and await self.authorized(context.bot, uid, cid)
        ]
        if not allowed:
            return False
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
        ok = await self.persist(context.bot)
        await message.reply_text(
            (
                "حُفظت البصمة المحددة للتعلم. "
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
