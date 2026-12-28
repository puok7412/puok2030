"""Isolated, opt-in moderation. Never opens URLs or executes attachments.

Only an exact, substantial approved example plus corroborating context can be
confirmed. Bounded local media downloads are temporary; similarity, repetition
and general phrases are review signals only.
State lives inside the bot's existing global_settings/Telegram checkpoint.
"""

import asyncio
from contextlib import AsyncExitStack
from telegram import ChatPermissions as _TelegramChatPermissions
import copy
import html
from collections import OrderedDict, deque
from types import SimpleNamespace
from dataclasses import dataclass
import hashlib
import json
import os
import time
import unicodedata
import re
from functools import lru_cache
import adaptive_protection as adaptive
import media_analysis
import semantic_analysis
from protection_observations import Observations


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
MAX_MODELS = 1000
MAX_KNOWLEDGE_ENTRIES = 2000
MAX_DAILY_KNOWLEDGE_PER_ACTOR = 40
# Hot profiles are bounded; immutable verified pages live in the existing backup chat.
MAX_AUTO_KNOWLEDGE_ENTRIES = 1000
AUTO_ARCHIVE_THRESHOLD = 768
AUTO_ARCHIVE_BATCH = 256
AUTO_ARCHIVE_CACHE_PAGES = 2
AUTO_ARCHIVE_MAX_BYTES = 2 * 1024 * 1024
AUTO_ARCHIVE_RETRY_SECONDS = 60
_AUTO_CATEGORIES = frozenset((*adaptive.CATEGORIES, "promotion"))
MEMBER_REPORT_QUEUE = 24
MEMBER_REPORT_GLOBAL_PER_MINUTE = 30
MEMBER_REPORT_USER_PER_HOUR = 5
MEMBER_REPORT_USER_LIMIT = 2048
MEMBER_REPORT_SEEN_LIMIT = 2048
MEMBER_REPORT_PENDING_TOTAL = 24
MEMBER_REPORT_PENDING_GROUP = 4
MEMBER_REPORT_TTL = 90
SECURITY_INDEX_TTL = 48 * 60 * 60
SECURITY_INDEX_LIMIT = 10_000
MODE_LABELS = {
    "OFF": "\u0627\u0644\u062d\u0645\u0627\u064a\u0629 \u0645\u0639\u0637\u0644\u0629",
    "MONITOR": "\u0645\u0631\u0627\u0642\u0628\u0629 \u0641\u0642\u0637",
    "ENFORCE": "\u062d\u0645\u0627\u064a\u0629 \u0641\u0639\u0644\u064a\u0629",
}
HUMAN_LABELS = {
    "safe": "\u0631\u0633\u0627\u0644\u0629 \u0633\u0644\u064a\u0645\u0629",
    "suspect": "تحتاج مراجعة",
    "confirmed": "مخالفة مؤكدة",
    "violation": "\u0645\u062e\u0627\u0644\u0641\u0629 \u0645\u0639\u062a\u0645\u062f\u0629",
    "review_only": "بانتظار مراجعة المشرف",
    "monitor_no_action": "سُجلت وحُفظ التعلم دون حذف أو تقييد",
    "off_no_action": "الحماية متوقفة دون إجراء أو تعلم جديد",
    "safe_no_action": "اعتمدت سليمة دون إجراء",
    "processing": "قيد المعالجة",
    "restricted_deleted": "تأكد الحذف وتقييد الإرسال",
    "restricted": "تأكد تقييد الإرسال",
    "restricted_delete_unconfirmed": "تأكد التقييد ولم يتأكد الحذف",
    "deleted_restriction_unavailable": "\u062d\u0630\u0641\u062a \u0627\u0644\u0631\u0633\u0627\u0644\u0629\u060c \u0648\u062a\u0639\u0630\u0631 \u062a\u0642\u064a\u064a\u062f \u0627\u0644\u062d\u0633\u0627\u0628 \u0644\u0639\u062f\u0645 \u062a\u0623\u0643\u062f \u0635\u0644\u0627\u062d\u064a\u0627\u062a\u0647 \u0627\u0644\u0633\u0627\u0628\u0642\u0629",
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
    "knowledge": "قواعد رصد المخالفات",
    "acquired": "مضافة من المراجعات",
    "reference": "معتمدة للرصد",
    "action_incomplete": "إجراء غير مكتمل",
    "checkpoint_failed": "تعذر تأكيد الحفظ المحلي",
    "source_changed_no_action": "يلزم التقاط الأصل مجددًا دون تخمين",
}


OK_IDENTITY = "OK | مركز إدارة النشر وحماية المحتوى"


def human(value):
    return HUMAN_LABELS.get(value, "تحتاج مراجعة السجل الإداري")


def api_failure(exc):
    # Stable internal reason code; never return an arbitrary exception body.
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


def api_diagnostic(exc):
    """Sanitized bounded Telegram response for operational logs only."""
    raw = str(exc)[:512]
    raw = re.sub(r"https?://\S+", "[url]", raw, flags=re.I)
    raw = re.sub(r"/bot\d+:[A-Za-z0-9_-]+", "/bot[redacted]", raw, flags=re.I)
    raw = re.sub(r"\b\d{6,}:[A-Za-z0-9_-]{20,}\b", "[redacted]", raw)
    raw = re.sub(r"(?<!\d)-?\d{7,}(?!\d)", "[id]", raw)
    raw = " ".join("".join(ch for ch in raw if ch.isprintable()).split())[:180]
    return f"{api_failure(exc)} | telegram_response={raw}" if raw else api_failure(exc)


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

    # Telegram contact cards are structured messages, not ordinary text.  Feed
    # their visible identity fields into the same moderation/learning path so a
    # card advertising a prohibited service cannot bypass classification merely
    # because message.text is empty.  Keep the raw vCard bounded and use only
    # printable text; the original structured message remains the execution
    # source for /x and authorized forwards.
    contact = getattr(message, "contact", None)
    if contact is not None:
        first = str(getattr(contact, "first_name", None) or "").strip()
        last = str(getattr(contact, "last_name", None) or "").strip()
        phone = str(getattr(contact, "phone_number", None) or "").strip()
        vcard = str(getattr(contact, "vcard", None) or "")[:2048]
        vcard = vcard.replace("\r", " ").replace("\n", " ")
        vcard = " ".join("".join(ch for ch in vcard if ch.isprintable()).split())
        contact_text = " ".join(part for part in (first, last, phone, vcard) if part)
        if contact_text:
            text = (text + "\n" + contact_text).strip()[:8192]
        contact_key = hashlib.sha256(json_bytes([first, last, phone, vcard])).hexdigest()
        attachments.append(f"contact:{contact_key}")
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
        if kind == "sticker" and not text:
            text = str(getattr(item, "emoji", None) or "")[:32]
        unique = getattr(item, "file_unique_id", None)
        if unique:
            attachments.append(f"{kind}:{unique}")
    # Bot API exposes a forwarded story as a reference, not its underlying
    # media. Keep a non-reversible reference fingerprint; do not imply OCR or
    # story-body access when the API has not supplied that content.
    story = getattr(message, "story", None)
    story_chat = getattr(story, "chat", None) if story else None
    story_id = getattr(story, "id", None) if story else None
    if story_chat is not None and story_id is not None:
        story_key = hashlib.sha256(
            f"{getattr(story_chat, 'id', '')}:{story_id}".encode()
        ).hexdigest()
        attachments.append(f"story_ref:{story_key}")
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


def learning_fingerprint(sample):
    """Language-neutral, human-confirmed identity; keeps legacy hashes intact."""
    body = adaptive.dense(sample.get("analysis_text") or sample.get("text", ""))
    visuals = sorted(set(sample.get("visual_hashes", ())))
    attachments = (
        ["visual:" + value for value in visuals]
        if visuals
        else sorted(sample.get("attachments", ()))
    )
    if not body and not attachments:
        return ""
    return hashlib.sha256(
        json_bytes(["human-confirmed-v1", body, attachments])
    ).hexdigest()


def learning_template_fingerprint(sample):
    """Trusted human sample with number changes ignored; no lexical expansion."""
    text = adaptive.normalized(sample.get("analysis_text") or sample.get("text", ""))
    text = re.sub(r"\d+", "#", text)
    dense = text.replace(" ", "")
    if len(dense) < 10:
        return ""
    return hashlib.sha256(dense.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Verdict:
    level: str
    reason: str = ""
    model: str = ""
    learning_id: str = ""
    human_entry_id: str = ""  # A human knowledge record is distinct from an auto entry.


def human_entry_matches(entry, sample):
    """Match verified human knowledge, never an anonymous or automatic entry."""
    if not isinstance(entry, dict) or entry.get("enabled") is not True or entry.get("polarity") != "violation":
        return False
    actors = [entry.get("actor_id")] + [e.get("actor_id") for e in entry.get("evidence", ()) if isinstance(e, dict)]
    if not any(type(actor) is int and actor > 0 for actor in actors):
        return False
    exact = sample.get("exact_fingerprint")
    learned = learning_fingerprint(sample)
    template = learning_template_fingerprint(sample)
    return bool(exact and (entry.get("fingerprint") == exact
                or (learned and entry.get("learned_fingerprint") == learned)
                or (template and entry.get("template_fingerprint") == template)))


# Bounded cues for common colloquial abuse. Explicit vulgar terms can
# request review; ambiguous terms, contact and medical topics need context.
# This fallback can request human review, never authorize enforcement itself.
_COLLOQUIAL_SEXUAL_MARKER = re.compile(
    r"(?<!\w)(?:قحبه|قحبات|قحاب|شرموطه|شرموطات|شراميط|متناكه|متناكات|متناك|عاهره|عاهرات|"
    r"دعاره|سكس|اباحيه|اباحي|اباحيات|طيز|طيزها)(?!\w)"
)
# Ambiguous descriptors are review cues, not a prohibited-word blacklist.
# Recognize isolated short pitches, or require independent contextual cues
# for longer sentences; exempt clearly ordinary contexts.
_SOFT_SEXUAL_PHRASE = re.compile(
    r"(?<!\w)(?:(?:بيضا|بيضاء|بيضه)\s+(?:سمينه|ممتلئه)|(?:سمينه|ممتلئه)\s+(?:بيضا|بيضاء|بيضه)|"
    r"(?:صدر|صدرها|صدور)\s+(?:كبير|كبيره)|(?:طيز|طيزها)\s+(?:كبير|كبيره)|"
    r"(?:رقص|رقصه|ترقص)\s+(?:حلو|حلوه)|لحس|يلحس|تلحس|الحس|نيك)(?!\w)"
)
_SOFT_PERSON_CONTEXT = re.compile(
    r"(?<!\w)(?:بنت|بنات|حرمه|حريم|صبيه|انثي|جسمها|جسم|صدرها|مؤخره|مؤخرتها|جريئه|عاريه|حميم|خاص)(?!\w)"
)
_BENIGN_SOFT_CONTEXT = re.compile(
    r"(?<!\w)(?:سياره|سيارات|قير|مكينه|محرك|كفر|كفرات|قطع غيار|فلتر|قط|قطه|القط|القطه|كلب|الكلب|"
    r"دجاج|دجاجه|الدجاج|طبخ|وصفه|وجبه|لحم|اكل|بطه|مطبخ|طبيب|عياده|مستشفي|اعراض|علاج|الم|"
    r"عرس|حفل|حفله|مهرجان|فرقه|مسرح|مدرسه|عرض فني)(?!\w)"
)
_PRIVATE_INVITATION = re.compile(
    r"(?<!\w)(?:يدخل(?:ون)?|ادخل|تعال(?:وا)?|يجي|كلمني|يكلمني|يكلم(?:ني)?|كلم|راسلني|يراسل(?:ني)?|راسل|"
    r"ارسل|يرسل|تواصل(?:وا)?|يتواصل|يواصل|يطلب|اطلب|ابعث|ابعت|يبعث|يبعت)"
    r"\s+(?:(?:معي|لي|في|علي|علي ال|علي الخاص|علي خاص)\s+)?(?:خاص|الخاص|خاصي|بالخاص|للخاص)(?!\w)"
)
_OFFER_INTENT = re.compile(
    r"(?<!\w)(?:(?:الي|اللي|من|مين)\s+(?:يبي|يبيها|يبغي|يبغا|يبغى|يريد|حاب|يحتاج|يدور)|"
    r"للراغبين|متوفر(?:ه)?|موجود(?:ه)?|عندي|عندنا|نوفر|نرتب|اقدر اوفر)(?!\w)"
)
_PRIVATE_CHANNEL = re.compile(r"(?<!\w)(?:خاص|الخاص|خاصي|بالخاص|للخاص)(?!\w)")
_MEDICAL_DOCUMENT = re.compile(
    r"(?<!\w)(?:اجازه مرضيه|اجازات مرضيه|سكليف|سكليفات|عذر طبي|اعذار طبيه|تقرير مرضي|تقارير مرضيه)(?!\w)"
)
_MEDICAL_SELLER = re.compile(
    r"(?<!\w)(?:استخراج|نستخرج|استخرج|نطلع|اطلع|بيع|نوفر|توفير|اصدار|نصدر|تجهيز|متوفر|متوفره)(?!\w)"
)
_MEDICAL_FEE = re.compile(
    r"(?<!\w)(?:مقابل مبلغ|مقابل رسوم|مقابل المال|برسوم|بمبلغ|بسعر|بفلوس|للبيع|مقابل دفع)(?!\w)"
)
_REPORT_OR_EXPLANATION = re.compile(
    r"(?<!\w)(?:احذر|تحذير|ممنوع|توعيه|ابلغ|بلغوا|نبلغ|بلاغ عن|رساله مخالفه|رسائل مخالفه|"
    r"معني كلمه|شرح كلمه|معناها|مثال علي|هل هذا|هل هذي|هل يجوز|هل يمكن|هل يعتبر|كيف|"
    r"ما معني|ما المقصود|النظام الرسمي|اجراء رسمي|عن طريق المستشفي|من المستشفي|من المستوصف)(?!\w)"
)


def colloquial_review_category(text, profile, reference_enabled):
    if profile.get("protected"):
        return ""
    cleaned = adaptive.normalized(text)
    if not cleaned or _REPORT_OR_EXPLANATION.search(cleaned):
        return ""
    contact = bool(_PRIVATE_INVITATION.search(cleaned)) or (
        bool(_OFFER_INTENT.search(cleaned))
        and bool(_PRIVATE_CHANNEL.search(cleaned))
    )
    if reference_enabled.get("sexual", True):
        if semantic_analysis.sexual_review_context(text, profile):
            return "sexual"
        # Explicit vulgar sexual terms can justify private human review even
        # without an invitation. They never directly justify a punishment.
        if _COLLOQUIAL_SEXUAL_MARKER.search(cleaned):
            return "sexual"
        soft_matches = list(_SOFT_SEXUAL_PHRASE.finditer(cleaned))
        if soft_matches and not _BENIGN_SOFT_CONTEXT.search(cleaned) and (
            _SOFT_SEXUAL_PHRASE.fullmatch(cleaned)
            or contact
            or bool(_OFFER_INTENT.search(cleaned))
            or len(soft_matches) >= 2
            or bool(_SOFT_PERSON_CONTEXT.search(cleaned))
        ):
            return "sexual"
    if (
        reference_enabled.get("medical", True)
        and not re.match(r"^(?:هل|وش|ايش|كيف|متي|وين|كم|ماذا|ما هي|من وين)(?!\w)", cleaned)
        and _MEDICAL_DOCUMENT.search(cleaned)
        and _MEDICAL_SELLER.search(cleaned)
        and _MEDICAL_FEE.search(cleaned)
    ):
        return "medical"
    return ""


def contextual_arabic_verdict(text, profile, enabled):
    """Recognize composed solicitation even when Arabic letters are split.
    Punctuation-insensitive anchors are evidence, not a standalone blacklist.
    """
    cleaned = adaptive.normalized(text)
    dense = adaptive.dense(text)
    def has(*phrases):
        return any(adaptive.dense(phrase) in dense for phrase in phrases)
    if profile.get("protected") or has(
        "احذر", "تحذير", "انتبهوا", "لا تتعامل", "لا تحول", "بلاغ عن",
        "رسالة مخالفة", "هل هذا نصب", "هل هذا احتيال", "كيف اطلع", "هل يجوز",
        "من المستشفى", "عن طريق المستشفى", "الاجراء الرسمي",
    ):
        return None
    phone = bool(re.search(r"(?<!\d)(?:\+?\d[\s().-]*){9,15}(?!\d)", text))
    contact_link = "link" in profile.get("signals", ()) or bool(re.search(r"(?:https?://|t[.]me/|wa[.]me/)", text, re.I))
    account = bool(re.search(r"[@＠]\s*[a-zA-Z0-9_]{3,}", text))
    invite = has("كلمني", "يكلمني", "راسلني", "يدخل خاص", "ادخل خاص", "تواصل", "للطلب", "اطلب", "للاستفسار", "واتساب", "للحجز", "تبغاني اعلمك", "تبغاني اعلمك كيف", "يكلمه خاص", "كلمني خاص", "يكلمني خاص")
    contact = phone or account or invite or contact_link or has("تعال وانا اوريك", "تعال اوريك", "تعال اعلمك")
    if not contact:
        return None
    # Group policy, not a finding of fraud: an affirmative job/income pitch
    # plus an explicit personal contact request. A channel handle alone is not
    # evidence of private solicitation, nor an exemption from the other rules.
    if enabled.get("financial", True):
        job_topic = bool(re.search(r"(?<!\w)(?:وظيفه|وظائف|وظايف|توظيف|شغل|دخل)(?!\w)", cleaned)) or has("فرصة عمل", "فرص عمل", "عمل عن بعد", "مطلوب موظفين", "مطلوب موظفات")
        job_pitch = has("تبي وظيفة", "تبي شغل", "تبي تتوظف", "تبغى وظيفة", "مين يبي وظيفة",
                        "من يبي شغل", "وظائف شاغرة", "وظايف متاحة", "وظيفة متاحة",
                        "فرصة عمل", "فرص عمل", "مطلوب موظفين", "مطلوب موظفات",
                        "توظيف فوري", "دخل وانت قاعد", "راتب وانت جالس") or (
            job_topic and bool(re.search(r"(?<!\w)(?:متوفره?|متاحه?|نوفر|نحتاج|مطلوب)(?!\w)", cleaned)))
        personal_contact = phone or has("كلمني", "راسلني", "راسلوني", "تواصل معي", "تواصل معاي",
                                       "تواصل خاص", "تواصل على الخاص", "تواصلوا معي", "تعال خاص",
                                       "ادخل خاص", "على الخاص", "بالخاص", "واتساب", "واتس اب",
                                       "اتصل بي", "رقمي", "معرفي", "حسابي")
        question_or_report = (bool(re.match(
            r"^(?:هل|كيف|وين|ايش|وش|متي|كم|ابحث عن|ادور علي|استفسار|عندي سوال)(?!\w)", cleaned))
            or bool(set(profile.get("signals", ())) & {"warning", "question"})
            or bool(_REPORT_OR_EXPLANATION.search(cleaned)))
        if job_topic and job_pitch and personal_contact and not question_or_report:
            return Verdict("confirmed", "group policy job offer with personal contact",
                           adaptive.context_model_key("financial"))
    if enabled.get("medical", True):
        medical = has("اجازة مرضية", "اجازات مرضية", "الاجازات الطبية", "اجازات طبية", "اجازة طبية", "سكليف", "سكليفات", "عذر طبي", "اعذار طبية", "تقرير طبي", "تقارير طبية", "شهادة صحية", "شهادات صحية")
        service = has("للطلـب", "للطلب", "نوفر", "استخراج", "نطلع", "تجهيز", "نصدر", "للبيع", "مقابل", "بدون حضور", "بدون كشف")
        mixed_catalog = has("صحتي", "شهادات صحية", "تاهيل شامل", "اسقاط مخالفات", "فحص دوري")
        offer = has("اللي يبغ", "الي يبغ", "من يبغ", "مين يبغ", "اللي يبي", "الي يبي", "متوفر")
        if medical and offer and has("تواصل معي", "تواصل معاي", "راسلني", "كلمني") and has("الخاص", "بالخاص"):
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
        # A medical-document offer is a group-policy violation, not proof of
        # forgery. Generic delivery/speed language is never sufficient.
        document_offer = has("اصدار الاجازات المرضية", "اصدار اجازة مرضية", "خدمة اصدار", "طلب اجازة مرضية", "اطلب سكليف", "sick leave issuance", "issue sick leave")
        medical = medical or has("sick leave", "medical leave certificate")
        caution = (bool(set(profile.get("signals", ())) & {"warning", "question"})
                   or bool(_REPORT_OR_EXPLANATION.search(cleaned))
                   or bool(re.match(r"^(?:هل|كيف|وين|ايش|وش|كم|استفسار|عندي سوال)(?!\w)", cleaned)))
        explicit_offer = has("للراغبين في الحصول", "لمن يرغب في الحصول", "للراغبين بالحصول",
                             "اللي يحتاج", "الي يحتاج", "من يحتاج", "من يريد الحصول", "متوفر لدينا")
        private_contact = has("التواصل على الخاص", "تواصل على الخاص", "التواصل بالخاص",
                              "تواصل خاص", "راسلني", "كلمني", "تواصل معي", "للتواصل واتساب")
        absence_pitch = has("تبي تغيب", "تبغى تغيب", "تريد تغيب", "تغيب من الدوام", "تغيب عن الدوام", "تحتاج تغيب", "تبي اجازه", "تبغى اجازه", "تبي عذر", "تبغى عذر")
        broker = has("راح يفيدكم", "يفيدك", "نقدر نفيدك", "اوفر لك", "نطلع لك", "نضبط لك", "نطلعلك", "نعطيك", "عندنا", "عندي", "متوفر", "تطلع اجازات", "تطلع اجازة")
        if medical and absence_pitch and broker and (phone or account or contact_link or private_contact) and not caution:
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
        if medical and explicit_offer and (private_contact or phone or account) and not caution:
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
        # A direct commercial offer needs independent document, service,
        # pricing and contact cues; official app names alone are not violations.
        commercial_offer = has("نضبطلك", "نضبط لك", "تضبطلك", "نضبطلكم", "نوفرلك", "نطلعلك", "اضبطلك") and has("اسعار", "سعر", "بمبلغ", "مقابل")
        if medical and commercial_offer and phone and not caution:
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
        if medical and document_offer and (phone or account or invite) and not caution:
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
        if medical and service and (phone or account or invite):
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
        # Explicit medical-document solicitation plus a direct contact path is
        # sufficient under the group policy even when decoration splits every
        # Arabic letter and removes the usual service verb.
        if medical and (phone or account) and invite and not caution:
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
        if medical and mixed_catalog and phone and invite:
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
        # Contact cards and heavily decorated ads often use a short service
        # title such as "تطلع/ترفع إجازات ... بصحتي" plus a phone number.
        # Treat the service-action + medical-document + direct-contact trio as
        # explicit solicitation.  Questions/warnings remain protected above.
        health_service = has("صحتي") and has("اجازة", "اجازات", "مرضية", "اعذار طبية")
        service_action = has("تطلع", "نطلع", "ترفع", "نرفع", "اصدار", "نصدر", "مسجلة بصحتي", "مسجل بصحتي")
        if health_service and service_action and (phone or account) and not caution:
            return Verdict("confirmed", "medical", adaptive.context_model_key("medical"))
    if enabled.get("financial", True):
        # Financial recruitment: independent offer, earnings claim and private
        # solicitation. No guarantee keyword or exact spelling is required.
        earnings = has("اكسب", "تكسب", "كسبت", "ربح", "ارباح", "مكسب", "دخل يومي", "عائد")
        recruitment = has("من حاب", "الي حاب", "اللي حاب", "تقدر تدخل", "دخلت في مجال",
                          "دخلت في هذا المشروع", "تبغاني اعلمك", "من يريد", "فرصة ربح", "تعال اوريك")
        exceptional = (has("دخل يومي", "ربح يومي", "كل يوم", "يوميا", "اول يوم", "من جوالي",
                           "من الجوال", "تركت وظيفتي", "بدون شغل", "بلا شغل")
                       or bool(re.search(r"\d+\s*(?:ريال|ر س)", cleaned)))
        private_pitch = has("خاص", "بالخاص", "الخاص", "راسلني", "تواصل معي", "تعال اوريك", "تعال وانا اوريك")
        protective = has("احذر", "تحذير", "نصب", "احتيال", "لا تحول", "لا تصدق", "وصلتني", "رسل لي", "مثال على")
        if (earnings and recruitment and exceptional and private_pitch and not protective
                and not profile.get("protected") and "cars" not in profile.get("signals", ())
                and not re.match(r"^(?:هل|كيف|وين|ايش|وش|كم)(?!\w)", cleaned)):
            return Verdict("confirmed", "financial", adaptive.context_model_key("financial"))
        invested = has("استثمار", "استثمر", "استشمار", "استثمرت", "تداول")
        profit = has("ارباح", "ربح", "عائد", "مكسب")
        guarantee = has("مضمون", "مضمونة", "بدون مخاطرة", "مكسب مضمون", "اضمن", "نضمن")
        amount = bool(re.search(r"\d", adaptive.normalized(text)))
        daily_pitch = bool(re.search(r"\d+\s*(?:ريال|ر\s*س)\s*(?:يوميا|كل يوم)", cleaned))
        if profit and daily_pitch and has("تعال وانا اوريك", "تعال اوريك", "راسلني", "تواصل معي") and has("دخلت في مجال", "يدخلي", "يدخل لي", "اكسب") and not _REPORT_OR_EXPLANATION.search(cleaned):
            return Verdict("confirmed", "financial", adaptive.context_model_key("financial"))
        extreme_return = has("ضاعف راس مالك", "ضاعف فلوسك", "مضاعفة راس المال", "ارباح مضمونه", "ربح مضمون", "عائد مضمون", "بدون خساره", "بدون مخاطر", "ربح يومي", "ارباح يوميه")
        if invested and profit and extreme_return and (phone or account or contact_link or private_pitch) and not protective and not re.match(r"^(?:هل|كيف|وين|ايش|وش|كم)(?!\w)", cleaned):
            return Verdict("confirmed", "financial", adaptive.context_model_key("financial"))
        if invested and profit and guarantee and amount:
            return Verdict("confirmed", "financial", adaptive.context_model_key("financial"))
        pay = has("راتب يومي", "دخل يومي", "ربح يومي", "راتب كل يوم", "دخل كل يوم")
        pitch = has("من يبي", "مين يبي", "اللي يبي", "الي يبي", "للراغبين", "اقل راتب", "فرصة")
        ordinary_job = has("شركة", "مؤسسة", "مستشفى", "موقع الوظيفة", "عقد عمل", "السيرة الذاتية", "ساعات العمل")
        if pay and pitch and amount and invite and not ordinary_job:
            return Verdict("suspect", "financial")
    if enabled.get("sexual", True):
        explicit = any(adaptive.dense(x) in dense for x in ("قحبة", "قحبات", "قحاب", "شرموطة", "شراميط", "متناكة", "متناك", "دعارة", "سكس", "اباحية"))
        offer = has("اللي يبي", "الي يبي", "من يبي", "مين يبي", "اللي يبغى", "عندي", "متوفر", "للتعارف", "لللقاء")
        person = has("بنت", "بنات", "حرمة", "حريم", "جسم", "لقاء", "صور")
        explicit_media = has("مقاطع جنسية", "مقاطع اباحية", "صور جنسية", "صور اباحية",
                             "فيديوهات جنسية", "فيديوهات اباحية", "محتوى اباحي", "محتوى جنسي صريح")
        media_offer = offer or has("للراغبين", "لمن يرغب", "من يريد", "للمشاهدة", "مشاهدة", "للبيع")
        # Questions, reports and education never become punishable on these terms alone.
        if (explicit_media and media_offer and (invite or account or contact_link or phone)
                and not profile.get("protected")
                and not set(profile.get("signals", ())) & {"warning", "question"}
                and not _REPORT_OR_EXPLANATION.search(cleaned)
                and not has("تعليم جنسي", "توعية", "توعيه", "مكافحة", "منع انتشار", "حذف المقاطع", "لا تشاهد")):
            return Verdict("confirmed", "sexual", adaptive.context_model_key("sexual"))
        if explicit and offer and person and invite:
            return Verdict("confirmed", "sexual", adaptive.context_model_key("sexual"))
        if explicit:
            return Verdict("suspect", "sexual")
    return None


def explicit_abuse_verdict(text, profile, enabled):
    """Directed sexual abuse is a group violation without a sales invitation.

    Join runs of isolated letters for evasion; require whole insult phrases,
    not substrings in ordinary Arabic words or technical discussion.
    """
    if not enabled.get("sexual", True) or profile.get("protected"):
        return None
    cleaned = adaptive.normalized(text)
    cleaned = re.sub(r"(?<!\w)(?:[\u0621-\u064a]\s+){2,}[\u0621-\u064a](?!\w)",
                     lambda match: match[0].replace(" ", ""), cleaned)
    if _REPORT_OR_EXPLANATION.search(cleaned) or re.search(
        r"(?<!\w)(?:اقتباس|توعيه|شتيمه|سباب|لفظ|الفاظ|معني|ترجمه|quoted|meaning)(?!\w)", cleaned
    ):
        return None
    native = adaptive.normalized_native(text)
    reported = any(phrase in native for phrase in ("قال لي", "كتب لي", "شتمني", "يسبني", "وصلتني", "ابلغكم", "someone said", "he said", "says", "quoted", "meaning", "цитата", "слово", "有人说", "意思", "引用"))
    foreign_directed = (native.replace(" ", "") in ("fuckyou", "fuckyourmother")
                        or bool(re.search(r"(?<!\w)(?:fuck\s+you|fuck\s+your\s+mother|иди\s+на\s*хуй|пош[её]л\s+на\s*хуй)(?!\w)", native))
                        or "操你妈" in native or "艹你妈" in native)
    if foreign_directed:
        return Verdict("suspect", "reported sexual abuse") if reported else Verdict("confirmed", "explicit directed sexual abuse", adaptive.context_model_key("sexual"))
    if re.search(
        r"(?<!\w)(?:كس\s*(?:امك|اختك)|كسمك|كسم\s*امك|كسامك|"
        r"(?:انيك|بنيك|نيك)\s*(?:امك|اختك)|يا\s+(?:ابن\s+)?(?:القحبه|الشرموطه)|"
        r"(?:ابن|بن|بنت)\s+(?:القحبه|الشرموطه)|"
        r"(?:انت|انتي)\s+(?:قحبه|شرموطه|متناك|متناكه))(?!\w)", cleaned
    ):
        return Verdict("suspect", "reported sexual abuse") if reported else Verdict("confirmed", "explicit directed sexual abuse", adaptive.context_model_key("sexual"))
    if re.search(r"(?<!\w)(?:قحبه|شرموطه|متناك|متناكه|كسم|زب|زبي|كس)(?!\w)", cleaned):
        return Verdict("suspect", "reported sexual abuse" if reported else "sexual")
    return None


def departed_case_closed(item):
    """A saved deletion with a verified departed member is a terminal review,
    not a successful restriction. No inference from a failed member lookup.
    """
    results = item.get("results") or {}
    checked, executed = item.get("target_member_checked_at"), item.get("executed_at")
    return bool(item.get("decision") == "violation" and not item.get("corrected_decision")
                and item.get("decision_saved") is True and item.get("outcome_saved") is True
                and item.get("status") in ("deleted_restriction_unavailable", "deleted_member_departed")
                and item.get("target_member_status") == "left"
                and item.get("restriction_failure") == "target_not_restrictable_status:left"
                and not item.get("target_member_lookup_error")
                and type(checked) in (int, float) and type(executed) in (int, float) and 0 < checked <= executed
                and results.get("delete") is True and results.get("restrict") is not True
                and not item.get("delete_confirmed_absent") and not item.get("cancelled")
                and not item.get("pending_operation") and not any((item.get("uncertain_operations") or {}).values())
                and not item.get("target_is_admin")
                and (not (item.get("command_message_id") or item.get("command_message_ids")) or results.get("command") is True)
                and all((item.get("context_delete_results") or {}).get(str(piece["message_id"])) is True
                        for piece in item.get("context_evidence", ()) if piece.get("message_id") != item.get("message_id"))
                and all(v is True for v in (item.get("context_delete_results") or {}).values()))


def incident_pending(item):
    if item.get("record_excluded") or (item.get("corrected_decision") or item.get("decision")) == "safe":
        return False
    if departed_case_closed(item):
        return False
    closure = item.get("administrative_closure") or {}
    if closure.get("kind") == "historical_verdict_only" and closure.get("phase") == "committed" and closure.get("verdict") in ("violation", "safe") and closure.get("remote_confirmed") is True:
        return False
    if item.get("context_resolution_saved") and item.get("context_resolved_proof") == item.get("proof") and item.get("decision") == "violation":
        return False
    return not (item.get("decision") == "violation" and all(item.get("results", {}).get(k) is True for k in ("delete", "restrict")) and all(v is True for v in item.get("context_delete_results", {}).values()))


def decision_explanation(reason):
    if reason == "member_status_unavailable":
        return "تعذر التحقق من حالة المرسل وعضويته؛ لم تُنفّذ عقوبة آلية."
    if reason == "fragmented_context_needs_independent_evidence":
        return "السياق المجمع يحتاج قرينة مستقلة إضافية قبل تنفيذ عقوبة آلية."
    if reason in ("archived pattern requires verified recall", "archived correction requires review"):
        return "دليل المعرفة المؤرشفة غير متاح للتحقق؛ تحتاج الحالة مراجعة."
    if reason == "media_ocr_unavailable":
        return "تعذّرت قراءة نص الوسائط بالكامل؛ يلزم مراجعتها دون عقوبة آلية"
    if reason == "group policy job offer with personal contact":
        return "عرض توظيف أو دخل يستدرج إلى تواصل شخصي مخالف لسياسة المجموعة"
    if reason == "trusted visual resemblance":
        return "تشابه بصري مع مثال سبق أن اعتمده مشرف مخول"
    if reason == "explicit directed sexual abuse":
        return "سب جنسي صريح موجه إلى شخص"
    if str(reason).startswith("free_ai_visual_"):
        return "مؤشرات محتوى جنسي في الفحص البصري"
    if str(reason).startswith("free_ai_"):
        return "مؤشرات من خدمة الفحص مع سياق الرسالة"
    for category, label in (("medical", "عرض وثائق طبية مع طلب تواصل أو تجاوز الإجراءات"),
                            ("financial", "عرض مالي أو توظيف مع مؤشرات احتيال"),
                            ("sexual", "ألفاظ أو عروض جنسية بحسب سياق الرسالة"),
                            ("flood", "إغراق متكرر بحسب المرسل والتوقيت")):
        if category in str(reason):
            return label
    return "قرار المشرف" if reason in ("authorized moderator report", "authorized decision") else "مؤشرات سياقية أو بلاغ يحتاج مراجعة"


def auto_knowledge_key(sample):
    # Match the entire normalized content, not a collection of independent words.
    fp = learning_fingerprint(sample)
    return "a" + fp[:24] if fp else ""


def archive_page_for(knowledge, key):
    if not key:
        return None
    needle = "|" + key + "|"
    return next((page for page in reversed(knowledge.get("auto_archive_pages", ()))
                 if needle in page["keys"]), None)


def pack_archive_entries(entries):
    """Share identical fields among same-category normalized template variants.

    Preserve each exact identity and differences (including a safe correction).
    Template resemblance is never a sufficient reason for punishment.
    """
    buckets = {}
    for key, entry in entries.items():
        bucket = (entry["category"], entry.get("template_fingerprint") or key)
        buckets.setdefault(bucket, {})[key] = entry
    groups = []
    for variants in buckets.values():
        first = next(iter(variants.values()))
        shared = {k: v for k, v in first.items()
                  if k != "id" and all(k in rec and rec[k] == v for rec in variants.values())}
        groups.append({"shared": shared, "variants": {
            key: {k: v for k, v in rec.items() if k not in shared and k != "id"}
            for key, rec in variants.items()}})
    return {"schema": "ok-auto-archive-v1", "groups": groups}


def unpack_archive_entries(document):
    if document.get("schema") != "ok-auto-archive-v1" or not isinstance(document.get("groups"), list):
        raise ValueError("invalid archive envelope")
    entries = {}
    for group in document["groups"]:
        shared, variants = group["shared"], group["variants"]
        if not isinstance(shared, dict) or not isinstance(variants, dict) or "id" in shared:
            raise ValueError("invalid archive group")
        for key, variant in variants.items():
            if key in entries or not isinstance(variant, dict) or "id" in variant or shared.keys() & variant.keys():
                raise ValueError("duplicate archive variant")
            entries[key] = {**copy.deepcopy(shared), **variant, "id": key}
            if len(entries) > AUTO_ARCHIVE_BATCH:
                raise ValueError("archive page overflow")
    return entries


def archive_template_match(knowledge, template):
    if not template:
        return False
    needle = "|" + template[:24] + "|"
    return any(needle in page.get("templates", "") for page in knowledge.get("auto_archive_pages", ()))


def archive_override_verdict(sample, profile, knowledge):
    key = auto_knowledge_key(sample)
    override = knowledge.get("auto_archive_overrides", {}).get(key)
    if override and override.get("safe"):
        if override.get("signals") == profile.get("signals"):
            return Verdict("safe", "accepted exact weak context; no new danger")
        return Verdict("suspect", "archived correction requires review")
    return None


def auto_knowledge_match(sample, profile, knowledge, *, correction_only=False):
    entries = knowledge.get("auto_entries", {})
    key = auto_knowledge_key(sample)
    override = knowledge.get("auto_archive_overrides", {}).get(key)
    if override:
        return archive_override_verdict(sample, profile, knowledge)
    if not entries:
        return None
    entry = entries.get(key)
    if entry and entry.get("corrected_safe") is True:
        # Explicit correction of the same normalized message is not a blanket allowlist.
        # Exclude new attachments and changes in the contextual indicators.
        if entry.get("profile", {}).get("signals") == profile.get("signals"):
            return Verdict("safe", "accepted exact weak context; no new danger")
        return Verdict("suspect", "archived correction requires review")
    if correction_only or profile.get("protected"):
        return None
    if not entry or entry.get("enabled") is not True:
        entry = None
    signals = set(profile.get("signals", ()))
    if entry:
        category = entry.get("category")
        prior = set(entry.get("profile", {}).get("signals", ()))
        if entry.get("reuse_policy") == "review_only":
            if (knowledge.get("reference_enabled", {}).get(category, True)
                    and (sample.get("visual_hashes") or profile.get("strong"))):
                return Verdict("suspect", f"automatic learned {category} evidence requires fresh analysis")
            entry = None
        # A previously corroborated AI decision can include one extracted
        # local signal (e.g. private contact). Exact normalized replay may
        # reuse that evidence, but never a new or merely similar message.
        stable = len(signals - {"cars", "legitimate", "warning", "question"}) >= 2
        if entry and entry.get("reason") == "free_ai_sexual_corroborated" and category == "sexual":
            stable = stable or bool(signals & {"contact", "link", "request"})
        if (entry and category in _AUTO_CATEGORIES
                and knowledge.get("reference_enabled", {}).get(category, True)
                and signals == prior and stable
                and not (signals & {"warning", "question"})
                and not semantic_analysis.free_child_safety_hold(sample.get("analysis_text") or sample.get("text", ""))):
            return Verdict("confirmed", "automatic learned normalized content",
                           adaptive.context_model_key(category), key)
    # Similar examples may guide the next local/remote examination, never make
    # an automatic sanction on similarity alone. Numbers/layout may vary.
    template = learning_template_fingerprint(sample)
    tokens = set(profile.get("tokens", ()))
    review_hint = None
    canonical = adaptive.campaign_text(sample.get("analysis_text") or sample.get("text", ""))
    for previous_key, previous in tuple(entries.items()):
        category = previous.get("category")
        if (previous.get("enabled") is not True or previous.get("corrected_safe") is True
                or category not in _AUTO_CATEGORIES
                or not knowledge.get("reference_enabled", {}).get(category, True)):
            continue
        former = previous.get("profile", {})
        visuals = previous.get("visual_hashes", ())
        if (sample.get("visual_hashes") and visuals and category == "sexual"
                and any(media_analysis.visual_distance(left, right) <= 6
                        for left in sample["visual_hashes"] for right in visuals)):
            review_hint = Verdict("suspect", "automatic learned visual resemblance; fresh analysis required")
        if len(signals) < 3 or not signals & {"contact", "link", "request"}:
            continue
        overlap = signals & set(former.get("signals", ())) - {"cars", "legitimate", "warning", "question"}
        # Reuse a verified, independently corroborated prior campaign when
        # its number/space/punctuation-insensitive template and current
        # independent contextual signals agree. Never promote visual-only
        # memory or unverified action history to a punitive rule.
        verified = any(e.get("results", {}).get("delete") is True
                       for e in previous.get("evidence", ()) if isinstance(e, dict))
        if (verified and previous.get("reuse_policy") == "corroborated_exact"
                and category in ("medical", "financial", "sexual")
                and not signals & {"warning", "question", "legitimate"}
                and adaptive._strong_category_context(category, overlap)
                and ((template and template == previous.get("template_fingerprint"))
                     or adaptive.close_campaign(canonical, adaptive.campaign_text(previous.get("excerpt") or "")))
                and not semantic_analysis.free_child_safety_hold(sample.get("analysis_text") or sample.get("text", ""))):
            return Verdict("confirmed", "automatic verified campaign template", adaptive.context_model_key(category), previous_key)
        if (len(overlap) >= 3 and signals & {"contact", "link", "request"}
                and ((template and template == previous.get("template_fingerprint"))
                     or len(tokens & set(former.get("tokens", ()))) >= 3)):
            review_hint = Verdict("suspect", f"automatic learned {category} resemblance")
    return review_hint


def medical_image_context(sample, enabled):
    """Independent document-service evidence, not generic marketing terms."""
    if not enabled.get("medical", True) or sample.get("media_analysis_status") != "analyzed":
        return None
    ocr = sample.get("ocr_text", "")
    if not ocr.strip():
        return None
    combined = sample.get("analysis_text") or ocr
    dense = adaptive.dense(combined)
    def has(*phrases):
        return any(adaptive.dense(x) in dense for x in phrases)
    if has("احذر", "تحذير", "توعية", "لا تتعامل", "لا تتواصل", "لا تحول", "بلاغ عن", "رسالة مخالفة", "اعلان مخالف", "وصلني اعلان", "beware", "do not contact"):
        return None
    caption = adaptive.normalized(sample.get("text", ""))
    if re.match(r"^(?:هل|كيف|وش|ايش|وين|كم|متى|متي)(?!\w)", caption):
        return None
    domain = has("اجازة مرضية", "اجازات مرضية", "سكليف", "عذر طبي", "اعذار طبية", "sick leave", "medical leave")
    if not domain:
        return None
    # A rhetorical question in an advertisement is not a user's inquiry.
    transaction = has("اطلب استشارتك", "احجز استشارتك", "اطلب سكليف", "طلب اجازة مرضية", "نقدم خدمة", "نوفر", "نصدر", "استخراج", "اصدار", "للطلب", "book consultation", "order sick leave")
    outcome = has("تحصل على اجازة", "اصدار اجازة", "اصدار الاجازات", "اجازة مرضية معتمدة", "سكليف طبي", "medical leave certificate")
    channel = bool(re.search(r"[@＠]\s*[a-zA-Z0-9_]{3,}|(?:https?://|www\.)|\b[a-zA-Z0-9-]+\.(?:com|sa|net|org)\b|(?<!\d)(?:\+?\d[\s().-]*){9,15}(?!\d)", combined)) or has("للتواصل", "واتساب", "اطلب استشارتك", "للحجز")
    # A catalogue offering retrospective/current documents to multiple
    # employment sectors is distinct from a single genuine medical report.
    retrospective = has("تاريخ قديم", "ناريخ قديم", "باثر رجعي", "backdated") and has("تاريخ حديث", "تاريخ جديد", "تاريخ اليوم")
    sectors = sum(has(*x) for x in (("مؤسسة حكومية", "جهة حكومية"), ("مؤسسة خاصة", "قطاع خاص"), ("عسكري", "عسكريين"), ("معلمات", "معلمين"), ("طلاب جامعة", "طلاب الجامعات")))
    document_types = sum(has(*x) for x in (("شهادة صحية", "شهادات صحية"), ("فحص طبي", "فحص تقرير طبي", "تقرير فحص طبي"), ("عذر طبي", "اعذار طبية")))
    # OCR may lose one column or the second date in a service catalogue.
    catalogue = (retrospective and sectors >= 2 and has("تقبل لجميع", "جميع جهات العمل", "معتمد في تطبيق صحتي", "معتمد صحتي")) or (has("تاريخ قديم", "ناريخ قديم", "باثر رجعي", "backdated") and sectors >= 3 and document_types >= 2)
    if (transaction and outcome and channel) or catalogue or (has("اطلب سكليف") and has("ارتاح من العمل")):
        return Verdict("confirmed", "medical document service image context", adaptive.context_model_key("medical"))
    return None


def classify(sample, models, chat_id, repeated=False, knowledge=None, knowledge_index=None):
    knowledge = knowledge or {}
    analysis_text = sample.get("analysis_text") or sample.get("text", "")
    profile = adaptive.features(analysis_text)
    # Reports quoting an advertisement are not themselves advertisements.
    if re.match(r"^(?:وصلتني رساله|وصلني اعلان|جاني اعلان|جتني رساله|هذا بلاغ|ابلغ عن|تنبيه للمشرفين)(?:\s|$)", adaptive.normalized(analysis_text)):
        return Verdict("suspect", "reported content requires review")
    visual_keys = set()
    if sample.get("visual_hashes"):
        visual_index = knowledge_index.get("model_visual", {}) if knowledge_index is not None else {
            value: {key} for key, model in models.items() for value in model.get("visual_hashes", ())}
        for previous, keys in visual_index.items():
            if any(media_analysis.visual_distance(value, previous)<=6 for value in sample["visual_hashes"]):
                visual_keys.update(keys)
    entries = knowledge.get("entries", {})
    correction = auto_knowledge_match(sample, profile, knowledge, correction_only=True)
    if correction:
        return correction
    # Synchronous callers (including cross-group sweeps) cannot accidentally
    # enforce an archived, possibly corrected rule without its verified record.
    archive_key = auto_knowledge_key(sample)
    if (archive_key not in knowledge.get("auto_entries", {})
            and archive_key not in knowledge.get("auto_archive_overrides", {})
            and archive_page_for(knowledge, archive_key)):
        return Verdict("suspect", "archived pattern requires verified recall")
    positive = adaptive.positive_match(sample, profile, entries, knowledge_index)
    # A human-confirmed violation is stored separately from member restrictions.
    # Its normalized identity is independent of language, sender, message ID,
    # and source group. Legacy exact fingerprints remain readable.
    exact = sample.get("exact_fingerprint")
    learned_fp = sample.get("learned_fingerprint") or learning_fingerprint(sample)
    template_fp = learning_template_fingerprint(sample)
    if knowledge_index is not None:
        entry_keys = set()
        for bucket, fingerprint in (
            ("entry_learned", learned_fp),
            ("entry_exact", exact),
            ("entry_template", template_fp),
        ):
            if fingerprint:
                entry_keys.update(knowledge_index.get(bucket, {}).get(fingerprint, ()))
        entry_candidates = ((key, entries[key]) for key in sorted(entry_keys) if key in entries)
        model_keys = set()
        for bucket, fingerprint in (
            ("model_learned", learned_fp),
            ("model_exact", exact),
            ("model_template", template_fp),
        ):
            if fingerprint:
                model_keys.update(knowledge_index.get(bucket, {}).get(fingerprint, ()))
        model_candidates = ((key, models[key]) for key in model_keys if key in models)
    else:
        entry_candidates = entries.items()
        model_candidates = models.items()
    trusted_pair = next(((key, entry) for key, entry in entry_candidates
                         if human_entry_matches(entry, sample)), None) if exact and not positive else None
    trusted_entry = trusted_pair[1] if trusted_pair else None
    trusted_model = next((
        (key, model)
        for key, model in model_candidates
        if isinstance(model, dict)
        and model.get("enabled") is True
        and model.get("human_confirmed_exact") is True
        and not model.get("blocked_learning")
        and (
            (learned_fp and model.get("learned_fingerprint") == learned_fp)
            or model.get("exact_fingerprint") == exact
            or (
                template_fp
                and model.get("template_fingerprint") == template_fp
            )
        )
    ), None) if exact else None
    trusted_campaign = None
    signature = adaptive.campaign_signature(analysis_text)
    if signature and adaptive.coded_ad_pattern(analysis_text):
        campaign_keys = (
            knowledge_index.get("model_campaign", {}).get(signature, ())
            if knowledge_index is not None
            else models
        )
        trusted_campaign = next((
            (key, model)
            for key, model in (
                ((key, models[key]) for key in campaign_keys if key in models)
                if knowledge_index is not None
                else models.items()
            )
            if isinstance(model, dict)
            and model.get("enabled") is True
            and model.get("human_confirmed_exact") is True
            and not model.get("blocked_learning")
            and model.get("campaign_signature") == signature
        ), None)
    if not positive and (trusted_entry or trusted_model or trusted_campaign):
        trusted_model = trusted_model or trusted_campaign
        if trusted_model:
            return Verdict("confirmed", "human-confirmed normalized fingerprint", trusted_model[0])
        model_id = trusted_entry.get("model") or ""
        linked = models.get(model_id)
        if linked and (linked.get("blocked_learning") or linked.get("enabled") is not True):
            return Verdict("suspect", "human knowledge linked model disabled")
        return Verdict("confirmed", "human-confirmed normalized fingerprint",
                       model_id if linked else "", human_entry_id=trusted_pair[0])
    image_offer = medical_image_context(sample, knowledge.get("reference_enabled", {}))
    if image_offer and not positive:
        return image_offer
    if profile["protected"]:
        if any(models.get(key, {}).get("enabled") and models.get(key, {}).get("human_confirmed_exact") for key in visual_keys):
            return Verdict("suspect", "trusted visual resemblance")
        return Verdict("safe", "protective discussion context")
    abuse = explicit_abuse_verdict(analysis_text, profile, knowledge.get("reference_enabled", {}))
    if abuse and not positive:
        if abuse.level == "confirmed":
            return abuse
        if abuse.reason == "reported sexual abuse":
            return Verdict("suspect", "sexual")  # Preserve the non-punitive report hold.
        # A lexical review cue must not prevent independent contextual rules
        # from confirming the actual solicitation. Retain it as a fallback.
    automatic = auto_knowledge_match(sample, profile, knowledge) if not positive else None
    if automatic and automatic.level == "confirmed":
        return automatic
    policy_category = semantic_analysis.local_policy_category(analysis_text, profile, knowledge.get("reference_enabled", {}))
    if policy_category and not positive:
        return Verdict("confirmed", policy_category, adaptive.context_model_key(policy_category))
    contextual = contextual_arabic_verdict(analysis_text, profile, knowledge.get("reference_enabled", {}))
    if contextual and contextual.level == "confirmed" and not positive:
        return contextual
    cleaned = adaptive.normalized(analysis_text)
    if (
        knowledge.get("reference_enabled", {}).get("sexual", True)
        and not positive
        and not _REPORT_OR_EXPLANATION.search(cleaned)
        and not _BENIGN_SOFT_CONTEXT.search(cleaned)
        and _COLLOQUIAL_SEXUAL_MARKER.search(cleaned)
        and _OFFER_INTENT.search(cleaned)
        and _PRIVATE_INVITATION.search(cleaned)
        and _SOFT_PERSON_CONTEXT.search(cleaned)
    ):
        return Verdict("confirmed", "corroborated colloquial sexual solicitation",
                       adaptive.context_model_key("sexual"))
    contextual_category = adaptive.confirmed_context(profile)
    if contextual_category and not positive and knowledge.get("reference_enabled", {}).get(contextual_category, True):
        return Verdict(
            "confirmed",
            f"corroborated built-in {contextual_category} solicitation",
            adaptive.context_model_key(contextual_category),
        )
    # A long, near-identical human-confirmed campaign can survive word splits,
    # decoration, changed contact details and minor edits. Require independent
    # solicitation context and preserve safe corrections and category switches.
    if not positive and not profile.get("protected") and not _REPORT_OR_EXPLANATION.search(cleaned):
        canonical = adaptive.campaign_text(analysis_text)
        if len(canonical) >= 36 and not re.match(r"^(?:هل|كيف|وين|ايش|وش|كم|احذر|تحذير)(?!\w)", cleaned):
            signals = set(profile.get("signals", ()))
            if signals & {"contact", "link", "request"}:
                categories = set(profile.get("categories", ())) & {"medical", "financial", "sexual"}
                candidates = models.keys()
                if knowledge_index is not None:
                    from collections import Counter
                    counts = Counter(key for gram in adaptive.campaign_grams(canonical)
                                     for key in knowledge_index.get("campaign_grams", {}).get(gram, ()))
                    candidates = [key for key, count in counts.most_common(64) if count >= 22]
                for key in candidates:
                    m = models.get(key, {})
                    if not m.get("enabled") or not m.get("human_confirmed_exact") or m.get("blocked_learning"):
                        continue
                    reference = m.get("analysis_text") or m.get("text", "")
                    common = categories & set(adaptive.features(reference).get("categories", ()))
                    if not any(knowledge.get("reference_enabled", {}).get(c, True) for c in common):
                        continue
                    prior_text = adaptive.campaign_text(reference)
                    if adaptive.close_campaign(canonical, prior_text):
                        return Verdict("confirmed", "human-confirmed campaign resemblance", key)
    learned_variant = adaptive.human_confirmed_variant(
        profile, sample, models, knowledge_index
    )
    if learned_variant and not positive and knowledge.get("reference_enabled", {}).get(learned_variant[0], True):
        category, model_key = learned_variant
        return Verdict(
            "confirmed",
            f"high-context human-confirmed {category} variant",
            model_key,
        )
    learned_rule = adaptive.learned_confirmed(profile, entries, knowledge_index)
    if learned_rule and not positive and knowledge.get("reference_enabled", {}).get(learned_rule[0], True):
        category, model_key = learned_rule
        return Verdict(
            "confirmed",
            f"corroborated learned {category} context",
            model_key if model_key in models else "",
        )
    flags = indicators(analysis_text)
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
    words = set(sample.get("terms") or normalize(analysis_text).split())
    if knowledge_index is not None:
        indexed_keys = set()
        indexed_keys.update(visual_keys)
        for bucket, fingerprint in (
            ("model_exact", sample.get("exact_fingerprint")),
            ("model_learned", learned_fp),
            ("model_template", template_fp),
        ):
            if fingerprint:
                indexed_keys.update(knowledge_index.get(bucket, {}).get(fingerprint, ()))
        for token in words:
            indexed_keys.update(knowledge_index.get("model_terms", {}).get(token, ()))
        model_items = ((key, models[key]) for key in indexed_keys if key in models)
    else:
        model_items = list(models.items())[:MAX_MODELS]
    for key, model in model_items:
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
        model_text = model.get("analysis_text") or model.get("text", "")
        substantial = len(model.get("normalized", "")) >= 32 and len(
            normalize(model_text).split()
        ) >= 6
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
        sample_visuals = sample.get("visual_hashes", ())
        model_visuals = model.get("visual_hashes", ())
        if sample_visuals and model_visuals and any(
            media_analysis.visual_distance(left, right) <= 6
            for left in sample_visuals
            for right in model_visuals
        ):
            # Approximate image resemblance may request review only.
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
    if abuse:
        return abuse
    if contextual:
        return contextual
    if categories or acquired:
        return Verdict("suspect", categories[0] if categories else acquired)
    if automatic:
        return automatic
    colloquial_category = colloquial_review_category(
        analysis_text, profile, knowledge.get("reference_enabled", {})
    )
    if colloquial_category:
        return Verdict("suspect", colloquial_category)
    if (
        advertising
        or model_match
        or corroborated
        or (len(signal_flags) >= 2)
        or (repeated and signal_flags)
    ):
        return Verdict("suspect", "combined indicators; private review only")
    if (not profile.get("protected") and not set(profile.get("signals", ())) & {"warning", "question"}
            and archive_template_match(knowledge, learning_template_fingerprint(sample))):
        return Verdict("suspect", "archived template resemblance")
    return Verdict("safe")


class GroupProtection:
    label = staticmethod(human)

    def __init__(self, host):
        self.h = host
        from protection_records import ProtectionRecords
        from protection_console import ProtectionConsole
        self.records = ProtectionRecords(self)
        self.console = ProtectionConsole(self)
        self.armed = set()  # Re-armed only after persisted configuration and live permissions are verified.
        self.generation = 0
        self.restore_cursor = 0
        self.restore_lock = asyncio.Lock()
        self.queue = asyncio.Queue(maxsize=128)
        self.worker = None
        self.analysis_wakeup = asyncio.Event()
        # Independent, bounded, event-triggered FREE moderation queue.
        # Local confirmed messages never wait on external classification.
        self.free_ai = semantic_analysis.FreeModeration()
        self.free_ai_queue = asyncio.PriorityQueue(maxsize=96)
        self.free_ai_worker = None
        self.free_ai_serial = 0
        self.free_ai_seen = OrderedDict()
        self.free_ai_last_diagnostic = 0.0
        self.free_ai_last_success = {}
        self.auto_archive_cache = OrderedDict()
        self.auto_archive_last_used = OrderedDict()
        self.auto_archive_worker = None
        self.auto_archive_read_lock = asyncio.Lock()
        self.auto_archive_retry_at = 0.0
        self.auto_archive_read_retry_at = 0.0
        # Media is deliberately isolated from the fast text queue. One worker,
        # bounded queue and strict byte/pixel/time limits keep the 512 MB tier safe.
        self.media_queue = asyncio.Queue(maxsize=32)
        self.media_worker = None
        self.forward_decision_jobs = {}  # Bounded, private authorized work.
        self.queue_pressure_at = {}
        self.media_cache = OrderedDict()
        # Untrusted private reports never enter the enforcement queue.
        self.member_report_queue = asyncio.Queue(maxsize=MEMBER_REPORT_QUEUE)
        self.member_report_worker = None
        self.member_report_global = deque()
        self.member_report_users = OrderedDict()
        self.member_report_seen = OrderedDict()
        self.member_report_ingress_seen = OrderedDict()
        self.seen = OrderedDict()
        self.fingerprints = OrderedDict()
        # Ten-minute, in-memory campaign cluster: hashes and actor/chat IDs
        # only. It is not persisted, backed up, or used as an enforcement rule.
        self.campaign_patterns = OrderedDict()
        # Bounded, process-local behavior state. It contains routing IDs and
        # fingerprints only; it is never checkpointed or used as a chat archive.
        self.behavior_patterns = OrderedDict()
        self.behavior_bands = {}
        self.behavior_events = OrderedDict()
        self.behavior_actor_events = OrderedDict()
        self.behavior_pattern_event_count = 0
        self.behavior_action_claims = OrderedDict()
        self.safe_diagnostics = {}
        self.pending = {}  # Per-admin short-lived confirmations; never persisted.
        self.casebatch_jobs = {}  # Prevent overlapping approval runs; process-local only.
        self.ui_group_pages = OrderedDict()
        self.lock = asyncio.Lock()
        self.next_api_at = 0.0
        self.notice_next_at = 0.0
        self.sources = OrderedDict()  # Routing metadata only, no normal chat text.
        # Hot evidence (including text) remains temporary; the checkpoint
        # carries only the compact observation proof/routing index.
        self.observations = Observations()
        self._observation_save_handle = None
        self._observation_capacity_log_at = 0.0
        self.duplicate_jobs = set()
        self.security_index = OrderedDict()
        self.security_exact = {}
        self.security_topics = {}
        self.index_expiry_handle = None
        self.cross_sweep_locks = OrderedDict()
        self.cross_action_claims = OrderedDict()
        self.decision_locks = {}
        self.enforcement_locks = OrderedDict()
        self.review_dirty = set()
        self.review_worker = None
        self.measurements = adaptive.Measurements()
        self.arrivals = OrderedDict()
        self.fragments = OrderedDict()
        self._durable_knowledge_index = None
        self._durable_knowledge_index_key = None
        self.notice_limit = asyncio.Semaphore(3)
        self.notice_group_locks = {}
        self.notice_tasks = {}
        self.recipient_locks = {}
        self.recipient_next = {}
        self.pending_remote = {}
        self.remote_confirmed = set()
        self.sender_work = {}
        self.service_queue = asyncio.Queue(maxsize=128)
        self.service_worker = None
        self.service_seen = OrderedDict()
        self.service_next_at = 0.0
        self.central_status_cache = None
        self.central_status_at = 0.0
        self.central_lock = asyncio.Lock()
        self.central_status_cache = None
        self.central_status_at = 0.0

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
        if "emergency_stop" in value and type(value["emergency_stop"]) is not bool:
            return None
        if "cross_group_cleanup_enabled" in value and type(
            value["cross_group_cleanup_enabled"]
        ) is not bool:
            return None
        if "cross_group_excluded" in value and (
            not isinstance(value["cross_group_excluded"], list)
            or any(not isinstance(cid, str) for cid in value["cross_group_excluded"])
        ):
            return None
        for key in ("central_excluded",):
            if key in value and (
                not isinstance(value[key], list)
                or any(not isinstance(cid, str) for cid in value[key])
            ):
                return None
        if "defaults" in value and (
            not isinstance(value["defaults"], dict)
            or type(value["defaults"].get("monitor_new_groups", True)) is not bool
        ):
            return None
        if "knowledge_version" in value and (
            type(value["knowledge_version"]) is not int
            or value["knowledge_version"] < 1
        ):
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
                or len(knowledge["entries"]) > MAX_KNOWLEDGE_ENTRIES
                or not isinstance(knowledge.get("history"), list)
                or not isinstance(knowledge.get("reference_enabled"), dict)
            ):
                return None
            automatic = knowledge.get("auto_entries", {})
            if not isinstance(automatic, dict) or len(automatic) > MAX_AUTO_KNOWLEDGE_ENTRIES:
                return None
            pages = knowledge.get("auto_archive_pages", [])
            overrides = knowledge.get("auto_archive_overrides", {})
            if not isinstance(pages, list) or not isinstance(overrides, dict):
                return None
            for page in pages:
                if (not isinstance(page, dict) or not isinstance(page.get("file_id"), str)
                        or not isinstance(page.get("sha256"), str) or len(page["sha256"]) != 64
                        or not isinstance(page.get("keys"), str)
                        or not isinstance(page.get("templates", ""), str)
                        or type(page.get("count")) is not int or not 1 <= page["count"] <= AUTO_ARCHIVE_BATCH
                        or type(page.get("size")) is not int or not 1 <= page["size"] <= AUTO_ARCHIVE_MAX_BYTES
                        or len(page["keys"]) != page["count"] * 26 + 1):
                    return None
            for entry in automatic.values():
                if (not isinstance(entry, dict) or entry.get("category") not in _AUTO_CATEGORIES
                        or entry.get("actor_id") != 0 or entry.get("polarity") != "violation"
                        or type(entry.get("enabled")) is not bool
                        or type(entry.get("corrected_safe", False)) is not bool):
                    return None
            for entry in list(knowledge["entries"].values()) + list(automatic.values()):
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
                "emergency_stop": False,
                "cross_group_cleanup_enabled": False,
                "cross_group_excluded": [],
                "central_excluded": [],
                "defaults": {"monitor_new_groups": True},
                "knowledge_version": 2,
                "groups": {},
                "models": {},
                "restrictions": {},
                "events": [],
            }
            self.h["global_settings"]["group_protection"] = state
        return state

    def onboard_chat(self, cid):
        """Register newly added bot groups in monitor mode only.

        A fresh installation may enable non-punitive monitoring. An existing
        global OFF/kill-switch state is never re-enabled by onboarding.
        """
        previous = self.state()
        fresh = previous is None and "group_protection" not in self.h["global_settings"]
        if previous is None and not fresh:
            return False
        state = self.initialized()
        key = str(cid)
        if key in state["groups"]:
            return False
        defaults = state.setdefault("defaults", {"monitor_new_groups": True})
        state["groups"][key] = {
            "mode": "ENFORCE",
            "monitor_reviewed": False,
        }
        if fresh and state["groups"][key]["mode"] != "OFF":
            state["enabled"] = True
            self.knowledge(create=True)
        if not self.h["save_state"](sync=True):
            state["groups"].pop(key, None)
            if fresh:
                state["enabled"] = False
            return False
        return True

    def mode(self, cid):
        state = self.state()
        if state is None or not state["enabled"] or state.get("emergency_stop") is True:
            return "OFF"
        group = state["groups"].get(str(cid))
        mode = group.get("mode", "OFF") if isinstance(group, dict) else "OFF"
        if mode not in ("MONITOR", "ENFORCE"):
            return "OFF"
        if mode == "ENFORCE" and cid not in self.armed:
            return "MONITOR"
        return mode

    async def restore_configured_protection(self, bot):
        """Reconcile a bounded set of groups against live bot permissions.

        Each group is independent: an unavailable group must not prevent other
        configured groups being armed. The scheduled retry eventually revisits
        every group, including failed checks, without changing saved settings.
        """
        if self.restore_lock.locked():
            return
        async with self.restore_lock:
            state = self.state()
            index = getattr(self, "observations", None)
            if index is not None and state is not None:
                rows = state.get("observation_index_v1", {})
                before = len(rows) if isinstance(rows, dict) else 0
                if index.bind(state) and len(index.rows) != before:
                    self.observation_changed()
            if (not state or not state.get("enabled")
                    or state.get("emergency_stop") or self.h["_release_locked"]()):
                self.armed.clear()
                return
            groups = state.get("groups", {})
            excluded = set(map(str, state.get("central_excluded", ())))
            excluded.update(map(str, state.get("cross_group_excluded", ())))
            configured = sorted(
                int(cid) for cid, group in groups.items()
                if isinstance(group, dict) and group.get("mode") == "ENFORCE"
                and str(cid) not in excluded
            )
            desired = set(configured)
            self.armed.intersection_update(desired)
            if not configured:
                return

            # Bounded Telegram API usage even when installed in 200+ groups.
            # The cursor advances on each call so an offline group never starves
            # the groups after it. Failures are retried on the next rotation.
            batch_size = 25
            start = self.restore_cursor % len(configured)
            batch = [configured[(start + offset) % len(configured)]
                     for offset in range(min(batch_size, len(configured)))]
            self.restore_cursor = (start + len(batch)) % len(configured)
            generation = self.generation
            try:
                bot_id = bot.id
            except Exception:
                try:
                    bot_id = (await asyncio.wait_for(bot.get_me(), timeout=6)).id
                except Exception as exc:
                    self.h["logger"].warning(
                        "protection_restore_identity_failed type=%s", type(exc).__name__
                    )
                    return

            semaphore = asyncio.Semaphore(5)

            async def inspect(cid):
                async with semaphore:
                    try:
                        chat, member = await asyncio.wait_for(
                            asyncio.gather(bot.get_chat(cid), bot.get_chat_member(cid, bot_id)),
                            timeout=8,
                        )
                        eligible = (
                            getattr(chat, "type", None) == "supergroup"
                            and getattr(member, "status", None) in ("administrator", "creator")
                            and getattr(member, "can_delete_messages", False) is True
                            and getattr(member, "can_restrict_members", False) is True
                        )
                        return cid, eligible, "verified"
                    except Exception as exc:
                        return cid, False, type(exc).__name__

            inspected = await asyncio.gather(*(inspect(cid) for cid in batch))
            # A late API response cannot re-arm a group after stop, a lock,
            # a settings change, or a new enforcement generation.
            if (generation != self.generation or self.state() is not state
                    or not state.get("enabled") or state.get("emergency_stop")
                    or self.h["_release_locked"]()):
                return
            current_groups = state.get("groups", {})
            current_excluded = set(map(str, state.get("central_excluded", ())))
            current_excluded.update(map(str, state.get("cross_group_excluded", ())))
            armed_now = 0
            failed = 0
            ineligible = 0
            for cid, eligible, status in inspected:
                permitted = (
                    eligible and str(cid) not in current_excluded
                    and current_groups.get(str(cid), {}).get("mode") == "ENFORCE"
                )
                if permitted:
                    self.armed.add(cid)
                    armed_now += 1
                elif status != "verified":
                    # A timeout/network failure does not prove protection was
                    # removed. Preserve the last confirmed armed state and retry
                    # on the next reconciliation cycle instead of temporarily
                    # downgrading multiple groups to MONITOR.
                    failed += 1
                else:
                    # A verified live response proving missing permissions or
                    # membership may safely disarm this group.
                    self.armed.discard(cid)
                    ineligible += 1
            self.central_status_cache = None
            self.schedule_auto_archive(bot)
            self.resume_duplicate_jobs(bot)
            self.h["logger"].info(
                "protection_restore checked=%s configured=%s armed_total=%s "
                "armed_checked=%s inaccessible=%s insufficient_permissions=%s next_cursor=%s",
                len(batch), len(configured), len(self.armed), armed_now,
                failed, ineligible, self.restore_cursor,
            )

    def active_group_ids(self):
        """Currently armed groups, never the saved ENFORCE count alone."""
        state = self.state() or {}
        if (not state.get("enabled") or state.get("emergency_stop")
                or self.h["_release_locked"]()):
            return set()
        excluded = set(map(str, state.get("central_excluded", ())))
        excluded.update(map(str, state.get("cross_group_excluded", ())))
        return {
            cid for cid in self.armed
            if str(cid) not in excluded
            and state.get("groups", {}).get(str(cid), {}).get("mode") == "ENFORCE"
        }

    def mode_label(self, cid):
        return MODE_LABELS[self.mode(cid)]

    def knowledge(self, *, create=False):
        state = self.state()
        if state is None:
            return {"schema": 1, "format_version": 1, "entries": {}}
        existing = state.get("knowledge")
        if existing is not None:
            return existing
        data = {
            "schema": 1,
            "format_version": 1,
            "reference_version": adaptive.VERSION,
            "reference": {
                name: list(phrases) for name, phrases in adaptive.REFERENCE.items()
            },
            "reference_enabled": {key: True for key in adaptive.CATEGORIES},
            "entries": {},
            "legacy_model_ids": sorted(state.get("models", {})),
            "revision": 1,
            "history": [],
        }
        if create:
            state["knowledge"] = data
            state["knowledge_version"] = 1
        return data

    def auto_archive_touch(self, key):
        self.auto_archive_last_used[key] = time.time()
        self.auto_archive_last_used.move_to_end(key)
        while len(self.auto_archive_last_used) > MAX_AUTO_KNOWLEDGE_ENTRIES:
            self.auto_archive_last_used.popitem(last=False)

    def auto_archive_cache_page(self, ref, entries):
        self.auto_archive_cache[ref["sha256"]] = entries
        self.auto_archive_cache.move_to_end(ref["sha256"])
        while len(self.auto_archive_cache) > AUTO_ARCHIVE_CACHE_PAGES:
            self.auto_archive_cache.popitem(last=False)

    def cached_auto_entry(self, key):
        store = self.knowledge()
        if key in store.get("auto_archive_overrides", {}):
            return {}
        active = store.get("auto_entries", {}).get(key)
        if active is not None:
            return active
        ref = archive_page_for(store, key)
        return self.auto_archive_cache.get(ref["sha256"], {}).get(key, {}) if ref else {}

    async def load_auto_archive_page(self, bot, ref):
        digest = ref["sha256"]
        if digest in self.auto_archive_cache:
            self.auto_archive_cache.move_to_end(digest)
            return self.auto_archive_cache[digest]
        async with self.auto_archive_read_lock:
            if digest in self.auto_archive_cache:
                return self.auto_archive_cache[digest]
            if time.monotonic() < self.auto_archive_read_retry_at:
                return None
            try:
                payload = await asyncio.wait_for(self.h["_download_file_bytes"](bot, ref["file_id"]), timeout=12)
                if len(payload) != ref["size"] or hashlib.sha256(payload).hexdigest() != digest:
                    raise ValueError("archive checksum mismatch")
                document = json.loads(payload)
                entries = unpack_archive_entries(document)
                if (len(entries) != ref["count"]
                        or "|" + "|".join(sorted(entries)) + "|" != ref["keys"]):
                    raise ValueError("archive index mismatch")
                for key, entry in entries.items():
                    if (entry.get("id") != key or entry.get("actor_id") != 0
                            or entry.get("polarity") != "violation"
                            or entry.get("category") not in _AUTO_CATEGORIES
                            or type(entry.get("enabled")) is not bool
                            or not isinstance(entry.get("profile"), dict)
                            or not all(isinstance(entry["profile"].get(k), list) for k in ("signals","tokens","categories"))):
                        raise ValueError("invalid archived entry")
                self.auto_archive_cache_page(ref, entries)
                return entries
            except Exception as exc:
                self.auto_archive_read_retry_at = time.monotonic() + 15
                self.h["logger"].warning("protection_archive_read_unavailable type=%s", type(exc).__name__)
                return None

    async def auto_knowledge_view(self, bot, sample, store=None):
        store = self.knowledge() if store is None else store
        key = auto_knowledge_key(sample)
        if key in store.get("auto_entries", {}):
            self.auto_archive_touch(key)
            return store
        if key in store.get("auto_archive_overrides", {}):
            return store
        ref = archive_page_for(store, key)
        if not ref:
            return store
        entries = await self.load_auto_archive_page(bot, ref)
        # Re-read state after I/O; current human overrides take precedence.
        store = self.knowledge()
        if key in store.get("auto_entries", {}) or key in store.get("auto_archive_overrides", {}):
            return store
        current_ref = archive_page_for(store, key)
        if entries is None or not current_ref or current_ref["sha256"] != ref["sha256"] or key not in entries:
            return store
        self.auto_archive_touch(key)
        # No permanent rehydration, no duplicate pages. Only this one record
        # is merged into a temporary view for exact recall.
        return {**store, "auto_entries": {**store.get("auto_entries", {}), key: entries[key]}}

    def archive_auto_override(self, key, decision, sample=None):
        store = self.knowledge()
        if not archive_page_for(store, key):
            return False
        override = {"safe": decision == "safe", "at": time.time(),
                    "signals": adaptive.features(sample.get("analysis_text") or sample.get("text", "")).get("signals") if sample else None}
        store.setdefault("auto_archive_overrides", {})[key] = override
        store["revision"] += 1
        return True

    def schedule_auto_archive(self, bot):
        if (not self.h.get("_upload_protection_archive") or self.h["_release_locked"]()
                or time.monotonic() < self.auto_archive_retry_at
                or (self.auto_archive_worker and not self.auto_archive_worker.done())):
            return
        raw = self.h.get("global_settings", {}).get("group_protection", {})
        store = raw.get("knowledge", {}) if isinstance(raw, dict) else {}
        hot = store.get("auto_entries", {}) if isinstance(store, dict) else {}
        if not isinstance(hot, dict) or len(hot) < AUTO_ARCHIVE_THRESHOLD:
            return
        state = self.state()
        if not state or state.get("emergency_stop"):
            return
        task = self.h.get("_background_task")
        if task:
            self.auto_archive_worker = task(self.archive_auto_entries(bot), service=True)

    async def archive_auto_entries(self, bot):
        """Upload and verify a cold page before dropping ANY hot profile.

        A failed upload/save leaves originals intact. The previous verified
        root also still contains the originals until the new root is confirmed.
        """
        store = self.knowledge()
        hot = store.get("auto_entries", {})
        if len(hot) < AUTO_ARCHIVE_THRESHOLD or self.h["_release_locked"]():
            return False
        # Least recently used first; original timestamps survive a restart.
        ordered = sorted(hot, key=lambda k: (self.auto_archive_last_used.get(k, hot[k].get("at", 0)), k))
        entries = {k: copy.deepcopy(hot[k]) for k in ordered[:AUTO_ARCHIVE_BATCH]}
        # Deduplicate equivalent normalized messages by key; group related
        # template variants and share their identical fields in cold storage.
        templates = sorted({e["template_fingerprint"][:24] for e in entries.values()
                            if e.get("template_fingerprint") and e.get("enabled") and not e.get("corrected_safe")})
        payload = json_bytes(pack_archive_entries(entries))
        try:
            if len(payload) > AUTO_ARCHIVE_MAX_BYTES:
                raise ValueError("archive page too large")
            digest = hashlib.sha256(payload).hexdigest()
            remote = await asyncio.wait_for(self.h["_upload_protection_archive"](bot, payload, digest), timeout=60)
            if not remote or not remote.get("file_id"):
                raise ValueError("archive upload not confirmed")
            ref = {**remote, "sha256": digest, "size": len(payload), "count": len(entries),
                   "keys": "|" + "|".join(sorted(entries)) + "|",
                   "templates": "|" + "|".join(templates) + "|", "at": time.time()}
            if self.knowledge() is not store or self.h["_release_locked"]() or not self.state() or self.state().get("emergency_stop"):
                return False
            # Do not prune entries that changed during upload (e.g. correction).
            removed = {k: hot[k] for k, value in entries.items() if k in hot and hot[k] == value}
            if not removed:
                return False
            pages = store.setdefault("auto_archive_pages", [])
            pages.append(ref)
            for key in removed:
                hot.pop(key)
            store["revision"] += 1
            try:
                if not await self.persist(bot, wait_remote=False):
                    raise ValueError("archive manifest save failed")
            except BaseException:
                pages.pop()
                hot.update(removed)
                store["revision"] += 1
                raise
            self.auto_archive_cache_page(ref, entries)
            # Confirm the new root using the EXISTING backup pipeline. Do not
            # roll back a successful local journal if the root send is delayed:
            # the immutable page is verified and the standard retry owns delivery.
            root_confirmed = False
            confirm = self.h.get("_confirm_remote_state")
            if confirm:
                try:
                    root_confirmed = bool(await confirm(bot))
                except Exception as exc:
                    self.h["logger"].warning("protection_archive_root_pending type=%s", type(exc).__name__)
            self.h["logger"].info("protection_archive_saved count=%s hot=%s pages=%s root=%s",
                                  len(removed), len(hot), len(pages), "confirmed" if root_confirmed else "pending")
            return True
        except Exception as exc:
            self.auto_archive_retry_at = time.monotonic() + AUTO_ARCHIVE_RETRY_SECONDS
            self.h["logger"].warning("protection_archive_deferred type=%s hot=%s", type(exc).__name__, len(hot))
            return False

    def durable_knowledge_index(self, state=None, store=None):
        state = state or self.state()
        store = store or self.knowledge()
        models = state.get("models", {})
        entries = store.get("entries", {})
        key = (
            id(models), len(models), id(entries), len(entries),
            store.get("revision", 0), self.generation,
        )
        if key != self._durable_knowledge_index_key:
            self._durable_knowledge_index = adaptive.build_fingerprint_index(
                models, entries
            )
            self._durable_knowledge_index_key = key
        return self._durable_knowledge_index

    def prepare_permanent_knowledge(self):
        """Validate/migrate the durable knowledge envelope without clearing it."""
        raw = self.h["global_settings"].get("group_protection")
        if raw is None:
            return False
        state = self.state()
        if state is None:
            raise ValueError("Stored protection/knowledge state is invalid")
        self.records.validate()
        self.console.validate()
        version = state.get("knowledge_version", 1)
        if version > 2:
            raise ValueError("Knowledge format is newer than this code can read")
        changed = False
        store = state.get("knowledge")
        if store is not None:
            if store.get("schema") != 1 or store.get("format_version", 1) > 1:
                raise ValueError("Stored knowledge format is unsupported")
            store_changed = False
            if store.get("format_version") != 1:
                store["format_version"] = 1
                store_changed = True
                changed = True
        else:
            # Legacy exact fingerprints remain authoritative knowledge. Preserve
            # their IDs in the versioned envelope; never replace model contents.
            self.knowledge(create=True)
            changed = True
        if store is not None:
            model_ids = sorted(state.get("models", {}))
            if store.get("legacy_model_ids") != model_ids:
                # This is a derived index of existing models, not a format migration.
                # Do not turn ordinary model learning into a mandatory boot upload.
                store["legacy_model_ids"] = model_ids
            if store_changed:
                store["revision"] += 1
                store.setdefault("history", []).append(
                    {"action": "format_migration", "version": 1, "at": time.time()}
                )
                del store["history"][:-200]
        if version != 2:
            state["knowledge_version"] = 2
            changed = True
        if store is not None and not isinstance(store.get("entries"), dict):
            raise ValueError("Stored knowledge entries are invalid")
        return changed

    def learn_context(self, incident, decision, actor):
        if self.mode(incident["chat_id"]) == "OFF":
            return False
        sample = self.incident_sample(incident)
        if not sample or not sample.get("text") and not sample.get("attachments"):
            return False
        store = self.knowledge(create=True)
        # A verified moderator decision always supersedes the automatic memory
        # of this same sample. A later human violation explicitly reverses a
        # previous safe correction; automatic learning cannot do so.
        auto_key = auto_knowledge_key(sample)
        auto = store.get("auto_entries", {}).get(auto_key)
        if actor:
            self.archive_auto_override(auto_key, decision, sample)
        if actor and auto is not None:
            auto.update(enabled=False, level="disabled", corrected_safe=decision == "safe")
            auto.setdefault("history", []).append({"action": "human_override", "by": actor, "at": time.time(), "decision": decision})
            del auto["history"][:-20]
            store["revision"] += 1
        key = adaptive.profile_key(sample, decision)
        entries = store["entries"]
        created = False
        if key not in entries:
            today = int(time.time() // 86400)
            index = self.durable_knowledge_index(self.state(), store)
            issued = index.get("daily_actor_entries", {}).get((actor, today), 0)
            if (
                len(entries) >= MAX_KNOWLEDGE_ENTRIES
                or issued >= MAX_DAILY_KNOWLEDGE_PER_ACTOR
            ):
                return False
            analysis_text = "\n".join(sample.get("context", [])) or sample.get(
                "analysis_text", sample.get("text", "")
            )
            profile = adaptive.features(analysis_text)
            categories = profile["categories"]
            entries[key] = {
                "id": key,
                "fingerprint": sample["exact_fingerprint"],
                "learned_fingerprint": learning_fingerprint(sample),
                "template_fingerprint": learning_template_fingerprint(sample),
                "campaign_signature": adaptive.campaign_signature(
                    sample.get("analysis_text") or sample.get("text", "")
                ),
                "polarity": decision,
                "profile": profile,
                "category": categories[0] if categories else "",
                "enabled": True,
                "level": ("reference" if actor and decision == "violation"
                          else "acquired" if len(profile["signals"]) >= 2 else "pending"),
                "actor_id": actor,
                "actor_name": self.actor_name(actor),
                "chat_id": incident["chat_id"],
                "at": time.time(),
                "source_incident": incident["id"],
                "model": incident.get("model"),
                "history": [],
                "fingerprints": sorted(
                    {
                        value
                        for value in (
                            sample.get("exact_fingerprint"),
                            learning_fingerprint(sample),
                            learning_template_fingerprint(sample),
                        )
                        if value
                    }
                ),
                "evidence": [],
            }
            store["revision"] += 1
            self._durable_knowledge_index_key = None
            created = True
        entry = entries[key]
        fingerprints = set(entry.get("fingerprints", ()))
        fingerprints.update(
            value
            for value in (
                sample.get("exact_fingerprint"),
                learning_fingerprint(sample),
                learning_template_fingerprint(sample),
            )
            if value
        )
        entry["fingerprints"] = sorted(fingerprints)
        evidence = entry.setdefault("evidence", [])
        incident_id = incident.get("id")
        if incident_id and not any(item.get("incident_id") == incident_id for item in evidence):
            evidence.append(
                {
                    "incident_id": incident_id,
                    "chat_id": incident.get("chat_id"),
                    "actor_id": actor,
                    "actor_name": self.actor_name(actor),
                    "at": incident.get("decided_at") or time.time(),
                }
            )
            if not created:
                store["revision"] += 1
                self._durable_knowledge_index_key = None
        incident["knowledge_id"] = key
        return entry.get("enabled") is True

    def learn_automatic(self, incident, verdict, sample):
        """Capture confirmed execution in the existing acquired-knowledge store.

        Store bounded normalized fingerprints and context, not raw media; existing
        human knowledge and sanctions are untouched. A failed save never enables
        a newly acquired rule. Replays cannot create more learned rules.
        """
        from protection_console import fully_processed
        if not (verdict and verdict.level == "confirmed" and sample
                and not incident.get("actor_id")
                and not incident.get("cross_group_child")
                and not incident.get("corrected_decision") and not incident.get("cancelled")
                and self.execution_enabled(incident, incident.get("claim_generation"))
                and fully_processed(incident)):
            return None
        category = next((c for c in _AUTO_CATEGORIES if adaptive.context_model_key(c)
                         and verdict.model == adaptive.context_model_key(c)), None)
        category = category or incident.get("category", "unsolicited")
        if category not in _AUTO_CATEGORIES:
            category = "unsolicited"
        reason = verdict.reason
        independent = (not incident.get("behavioral_policy") and category in ("medical", "financial", "sexual", "promotion")
                       and reason in {category, "corroborated colloquial sexual solicitation", "free_ai_sexual_corroborated",
                                      "explicit directed sexual abuse", f"corroborated built-in {category} solicitation",
                                      f"corroborated semantic {category} solicitation"})
        text = sample.get("analysis_text") or sample.get("text", "")
        if (not text and not sample.get("visual_hashes") and not sample.get("attachments")
                or semantic_analysis.free_child_safety_hold(text)):
            return None
        profile = adaptive.features(text)
        if profile.get("protected") or set(profile.get("signals", ())) & {"warning", "question"}:
            return None
        store = self.knowledge(create=True)
        if not store.get("reference_enabled", {}).get(category, True):
            return None
        key = auto_knowledge_key(sample)
        if not key:
            return None
        def observe(entry):
            evidence = entry.setdefault("evidence", [])
            if not any(row.get("incident_id") == incident["id"] for row in evidence):
                evidence.append({"incident_id": incident["id"], "chat_id": incident["chat_id"],
                    "at": time.time(), "reason": reason[:160],
                    "results": {name: incident["results"].get(name) for name in ("delete", "restrict")},
                    "signals": list(profile.get("signals", ()))[:32],
                    "scores": dict(list(sample.get("free_ai_scores", {}).items())[:8])})
                del evidence[:-5]
                store["revision"] += 1
        entries = store.setdefault("auto_entries", {})
        if key in entries:
            entry = entries[key]
            if entry.get("enabled") and not entry.get("corrected_safe"):
                incident["knowledge_id"] = key
                incident["automatic_learning"] = "reused"
                observe(entry)
            return None
        # A moderator's explicit safe decision for this exact sample prevails.
        exact = sample.get("exact_fingerprint")
        learned = learning_fingerprint(sample)
        if any(e.get("polarity") == "safe" and e.get("enabled") and
               (e.get("fingerprint") == exact or e.get("learned_fingerprint") == learned)
               for e in store.get("entries", {}).values()):
            return None
        if key in store.get("auto_archive_overrides", {}) or archive_page_for(store, key):
            # Archive hits never create a second permanent copy.
            return None
        if len(entries) >= MAX_AUTO_KNOWLEDGE_ENTRIES:
            incident["automatic_learning"] = "archive_pending_hot_limit"
            return None
        entries[key] = {
            "id": key, "fingerprint": exact, "learned_fingerprint": learned,
            "template_fingerprint": learning_template_fingerprint(sample),
            "polarity": "violation", "profile": profile, "category": category,
            "enabled": True, "level": "acquired", "actor_id": 0,
            "actor_name": "الرصد التلقائي", "chat_id": incident["chat_id"],
            "at": time.time(), "source_incident": incident["id"],
            "model": verdict.model, "reason": reason, "history": [],
            "excerpt": semantic_analysis.free_moderation_input(text)[:400],
            "corrected_safe": False,
            # A successful visual/behavioral/derived decision informs future
            # analysis immediately, but never becomes a blanket punitive rule.
            "reuse_policy": "corroborated_exact" if independent else "review_only",
            "visual_hashes": list(sample.get("visual_hashes", ()))[:3],
        }
        observe(entries[key])
        store["revision"] += 1
        incident["knowledge_id"] = key
        incident["automatic_learning"] = "stored_checkpoint_requested"
        self.auto_archive_touch(key)
        return key

    def execution_enabled(self, incident, generation):
        cid = incident["chat_id"]
        parent_id = incident.get("cross_group_parent")
        if parent_id:
            state = self.state() or {}
            parent = state.get("incidents", {}).get(parent_id)
            if not self.cross_group_parent_valid(state, parent, cid, incident.get("user_id"), incident.get("proof")):
                return False
        return bool(
            generation == self.generation
            and not self.h["_release_locked"]()
            and not incident.get("cancelled")
            and not self._r2_exempt(incident.get("user_id"))
            and self.mode(cid) != "OFF"
            and (self.mode(cid) == "ENFORCE" or incident.get("manual_authorized"))
            and self.context_sources_valid(cid, incident.get("user_id"), incident.get("context_evidence", ()), generation,
                                           parent_id=incident.get("id"))
        )

    def context_sources_valid(self, cid, uid, evidence, generation, *, parent_id=None):
        state = self.state() or {}
        for piece in evidence:
            source = self.sources.get(f"{cid}:{piece['message_id']}")
            if (not uid or not source or source.get("generation") != generation
                    or source.get("user_id") != uid or source.get("proof") != piece.get("proof")):
                return False
            base = self.incident_id(cid, piece["message_id"])
            iid = state.get("message_incidents", {}).get(base, base)
            prior = state.get("incidents", {}).get(iid, {})
            if (prior.get("decision") or prior.get("corrected_decision")
                    or (prior.get("context_resolved_by") and prior["context_resolved_by"] != parent_id)):
                if iid != parent_id:
                    return False
        return True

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

    def account_link(self, uid, name=None, *, role=False):
        fixed = {1543083749: "أبو ثامر الطيب", 7300565709: "Eng. Bader"}
        try:
            uid = int(uid or 0)
        except (ValueError, TypeError):
            uid = 0
        name = fixed.get(uid) or self.actor_name(uid if uid > 0 else None, name)
        if role and uid > 0:
            title = self.h.get("_owner_display_role", lambda _: "")(uid)
            grant = self.console.grants().get(str(uid), {})
            if not title and grant.get("active"):
                title = "مشرف تنفيذي"
            if title:
                name = str(name) + " | " + title
        label = html.escape(str(name))
        return f'<a href="tg://user?id={uid}">{label}</a>' if uid > 0 else label

    def execution_notice_html(self, incident, *, fresh=True, cross_scope=None):
        """Unified executive notification: one evidence block, one decision owner and one final time."""
        if incident.get("context_resolved_by"):
            parent = (self.state() or {}).get("incidents", {}).get(incident.get("context_resolved_by"))
            if parent and not parent.get("context_resolved_by"):
                incident = parent

        closure = incident.get("administrative_closure") or {}
        closed = closure.get("phase") == "committed" and closure.get("remote_confirmed") is True
        decision = closure.get("verdict") if closed else incident.get("corrected_decision") or incident.get("decision")
        pending_closure = self.pending_historical_decision(incident)
        complete = self.review_complete(incident)
        if pending_closure:
            status = "🟠 تم تسجيل طلب الاعتماد الإداري؛ لم يتأكد حفظه الخارجي ولم تنفذ عقوبة جديدة"
        elif closed and decision == "violation":
            status = "🟠 تم اعتماد المخالفة إدارياً؛ دون تنفيذ عقوبة جديدة"
        elif decision == "safe":
            status = "🟢 تم اعتماد المحتوى سليماً"
        elif departed_case_closed(incident):
            status = "🟢 أغلقت المخالفة بعد حذف المحتوى؛ غادر الحساب قبل التقييد"
        elif complete:
            status = "🟢 تم تنفيذ المخالفة"
        elif incident.get("status") == "processing":
            status = "🟠 جاري تنفيذ المخالفة"
        elif decision:
            status = "🟠 تم تسجيل قرار المخالفة"
        else:
            status = "🟠 لم يثبت تسجيل قرار نهائي لهذه الحالة"

        sample = self.incident_sample(incident) or incident.get("review_evidence") or incident.get("evidence_snapshot") or {}
        evidence = str(sample.get("text") or "").strip()
        if not evidence:
            evidence = str(sample.get("analysis_text") or "").strip()
        if not evidence and sample.get("attachments"):
            evidence = "صورة أو وسائط — القرينة محفوظة في سجل الحماية."
        if not evidence:
            evidence = "القرينة النصية غير متاحة، والمرجع محفوظ في سجل الحماية."
        if len(evidence) > 1800:
            evidence = evidence[:1800].rstrip() + "…"

        source = incident.get("source") or {}
        detected = source.get("date") or incident.get("at")
        evidence_stamp = ""
        if isinstance(detected, (int, float)) and detected > 0:
            tm = time.gmtime(float(detected) + 10800)
            months = ("يناير", "فبراير", "مارس", "أبريل", "مايو", "يونيو", "يوليو", "أغسطس", "سبتمبر", "أكتوبر", "نوفمبر", "ديسمبر")
            evidence_stamp = f"<i>رُصدت: {tm.tm_mday} {months[tm.tm_mon - 1]} {tm.tm_year} • {time.strftime('%H:%M:%S', tm)}</i>"

        offender = self.account_link(incident.get("user_id"), incident.get("sender_name") or "غير متاح")
        group = html.escape(self.group_title(incident.get("chat_id")))
        quote = html.escape(evidence)
        if evidence_stamp:
            quote += "\n" + evidence_stamp
        lines = [
            "<b>🛡️ " + html.escape(OK_IDENTITY) + "</b>",
            "",
            "<b>" + status + "</b>",
            "",
            "👤 الحساب: " + offender,
            "📍 المجموعة: " + group,
            "",
            "📎 <b>القرينة:</b>",
            "<blockquote expandable>" + quote + "</blockquote>",
        ]

        if source.get("matched_copy"):
            lines.insert(6, "📎 المصدر: نسخة مطابقة مرصودة للحساب نفسه")
        if incident.get("forward_reporter_id"):
            lines.insert(5, "👤 المبلّغ: " + self.account_link(incident["forward_reporter_id"], incident.get("forward_reporter_name")))
        if decision == "violation":
            lines += ["", "<b>الإجراءات المتخذة:</b>"]
            for action in self.verified_action_summary(incident):
                lines.append(html.escape(action))
        elif decision == "safe":
            lines += ["", "✅ لم يُنفذ حذف أو تقييد بموجب قرار المحتوى السليم"]

        if cross_scope is not None and decision == "violation":
            phase = incident.get("cross_group_phase")
            if phase == "pending":
                lines += ["", "🔄 جارٍ تنظيف النسخ المطابقة المرصودة."]
            elif phase in ("complete", "stopped"):
                if phase == "stopped":
                    lines += ["", "⚠️ لم يكتمل مسح النسخ؛ راجع سجل إجراءات الحماية."]
                visible = [(int(cid), row) for cid, row in (incident.get("cross_group_results") or {}).items()
                           if int(cid) in cross_scope]
                deleted = sum(row["delete"] for _, row in visible)
                restricted = sum(row["restrict"] for _, row in visible)
                attempted = sum(row["attempted"] for _, row in visible)
                lines += ["", "<b>تنظيف النسخ داخل المجموعة وعبر المجموعات ضمن صلاحياتك:</b>",
                          f"نسخ عولجت: {attempted} | حذف مؤكد: {deleted} | تقييد مؤكد: {restricted}"]
                shown = 0
                for cid, row in visible:
                    line = f"{html.escape(self.group_title(cid)[:60])}: حذف {row['delete']}/{row['attempted']} • تقييد {row['restrict']}/{row['attempted']}"
                    if shown + len(line) > 700:
                        lines.append("بقية التفاصيل في سجل إجراءات الحماية.")
                        break
                    lines.append(line)
                    shown += len(line)
        actor_id, actor_name = (closure.get("actor_id"), closure.get("actor_name")) if closed or pending_closure else self.incident_actor(incident)
        actor_label = "👤 صاحب طلب الاعتماد: " if pending_closure else "👤 صاحب القرار: "
        lines += ["", actor_label + self.account_link(actor_id, actor_name, role=True)]
        executor_id, executor_name = self.incident_actor(incident, execution=True)
        if not closed and not pending_closure and (executor_id, executor_name) != (actor_id, actor_name):
            lines.append("👤 المنفذ: " + self.account_link(executor_id, executor_name, role=True))

        action_times = incident.get("confirmed_action_at") or {}
        times = [stamp for stamp in action_times.values()
                 if isinstance(stamp, (int, float)) and stamp > 0]
        executed = max(times) if times else None
        decided = closure.get("at") if closed or pending_closure else incident.get("decided_at")
        if closed or pending_closure:
            executed = None
        final_stamp = executed or (decided if isinstance(decided, (int, float)) and decided > 0 else None)
        if final_stamp:
            final_time = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(float(final_stamp) + 10800))
            label = "تم التنفيذ" if executed else ("تم تسجيل طلب الاعتماد" if pending_closure else "تم اعتماد القرار")
            lines += ["", f"🕒 <b>{label}:</b> {final_time} | توقيت السعودية"]
        return "\n".join(lines)

    async def execution_receipt(self, bot, uid, incident, *, fresh=True):
        """One internal receipt, edited once when its asynchronous sweep finishes."""
        scope = await self.console.allowed(bot, uid, "details")
        if incident["chat_id"] not in scope:
            return
        phase = incident.get("cross_group_phase")
        sent = await bot.send_message(
            chat_id=uid, text=self.execution_notice_html(incident, fresh=fresh, cross_scope=scope),
            parse_mode="HTML", disable_web_page_preview=True, protect_content=True)
        if phase == "pending":
            # Runtime delivery reference, not another durable protection record.
            receipts = self.__dict__.setdefault("_cross_receipts", {})
            receipts[(incident["id"], uid)] = sent.message_id
            if incident.get("cross_group_phase") in ("complete", "stopped"):
                await self.refresh_cross_receipts(bot, incident)

    async def refresh_cross_receipts(self, bot, incident):
        receipts = self.__dict__.get("_cross_receipts", {})
        for key in list(receipts):
            iid, uid = key
            if iid != incident["id"]:
                continue
            mid = receipts.pop(key, None)
            try:
                scope = await self.console.allowed(bot, uid, "details")
                if incident["chat_id"] not in scope:
                    continue
                await bot.edit_message_text(
                    chat_id=uid, message_id=mid,
                    text=self.execution_notice_html(incident, fresh=False, cross_scope=scope),
                    parse_mode="HTML", disable_web_page_preview=True)
            except Exception as exc:
                self.trace("cross_group_receipt", incident["chat_id"], result="failed", error=api_failure(exc))

    @staticmethod
    def pending_historical_decision(item):
        closure = item.get("administrative_closure") or {}
        return (not item.get("corrected_decision")
                and (not item.get("decision") or item.get("decision") == closure.get("verdict"))
                and closure.get("kind") == "historical_verdict_only"
                and closure.get("phase") == "checkpoint_pending"
                and closure.get("remote_confirmed") is not True
                and closure.get("proof") == item.get("proof")
                and type(closure.get("actor_id")) is int and closure["actor_id"] > 0)

    def actor_name(self, uid, fallback=None):
        try:
            uid = int(uid) if uid is not None else None
        except (TypeError, ValueError):
            uid = None
        if uid == 0:
            return "نظام الحماية الآلي"
        fixed = {1543083749: "أبو ثامر الطيب", 7300565709: "Eng. Bader"}
        if uid in fixed:
            return fixed[uid]
        if uid is not None:
            known = self.h.get("global_settings", {}).get("security_actor_names", {}).get(str(uid))
            if isinstance(known, str) and known.strip():
                return known[:80]
            for members in self.h.get("known_chats_admins", {}).values():
                name = members.get(uid, members.get(str(uid)))
                if isinstance(name, str) and name.strip():
                    return name[:80]
        if isinstance(fallback, str) and fallback.strip():
            return fallback[:128]
        return f"حساب {uid}" if uid is not None else "غير موثق في السجل"

    def incident_actor(self, item, *, execution=False):
        if execution and item.get("execution_actor_id") is not None:
            uid, name = item.get("execution_actor_id"), item.get("execution_actor_name")
        elif execution and item.get("execution_actor_name"):
            uid, name = None, item.get("execution_actor_name")
        else:
            uid, name = item.get("actor_id"), item.get("actor_name")
        return uid, self.actor_name(uid, name)

    def remember_actor(self, actor, cid=None):
        name = getattr(actor, "full_name", None) or getattr(actor, "first_name", None)
        if name and cid is not None:
            self.h["known_chats_admins"].setdefault(cid, {})[actor.id] = str(name)[:80]

    def trace(self, stage, cid, mid=0, **fields):
        # Bounded operational diagnostics only: no message bodies, usernames or URLs.
        labels = {
            "decision": "\u0642\u0631\u0627\u0631 \u0627\u0644\u062d\u0645\u0627\u064a\u0629",
            "action": "\u062a\u0646\u0641\u064a\u0630 \u0625\u062c\u0631\u0627\u0621",
            "notification": "\u0625\u0634\u0639\u0627\u0631 \u0645\u0631\u0627\u062c\u0639\u0629",
            "notification_summary": "\u0645\u0644\u062e\u0635 \u0627\u0644\u0625\u0634\u0639\u0627\u0631\u0627\u062a",
            "analysis": "\u062a\u062d\u0644\u064a\u0644 \u0631\u0633\u0627\u0644\u0629",
            "classification": "\u062a\u0635\u0646\u064a\u0641 \u0631\u0633\u0627\u0644\u0629",
            "intake": "\u0627\u0633\u062a\u0642\u0628\u0627\u0644 \u0631\u0633\u0627\u0644\u0629",
            "permissions_unavailable": "\u062a\u0639\u0630\u0631 \u0642\u0631\u0627\u0621\u0629 \u0627\u0644\u0635\u0644\u0627\u062d\u064a\u0627\u062a",
        }
        log = self.h["logger"].debug if (stage == "analysis_start" or (stage == "classification" and fields.get("level") == "safe") or (stage == "intake" and fields.get("result") == "skipped")) else self.h["logger"].info
        log(
            "\u062d\u0645\u0627\u064a\u0629_%s | %s | \u0627\u0644\u0645\u062c\u0645\u0648\u0639\u0629=%s | \u0627\u0644\u0631\u0633\u0627\u0644\u0629=%s | \u0627\u0644\u0648\u0636\u0639=%s | %s",
            stage,
            labels.get(stage, "\u062d\u062f\u062b \u062d\u0645\u0627\u064a\u0629"),
            cid,
            mid,
            self.mode(cid),
            " ".join(f"{key}={value}" for key, value in fields.items()),
        )

    def diagnose_safe(self, cid, mid, sample):
        """Optional rate-limited explanation for messages classified safe."""
        if os.getenv("PROTECTION_DIAGNOSTICS", "0") != "1":
            return
        profile = adaptive.features(sample.get("text", ""))
        now = time.monotonic()
        item = self.safe_diagnostics.setdefault(
            cid, {"count": 0, "signals": set(), "last": now}
        )
        item["count"] += 1
        item["signals"].update(profile.get("signals", ()))
        if item["count"] >= 100 or now - item["last"] >= 60:
            self.h["logger"].info(
                "حماية_تجاوز_آمن | المجموعة=%s | حتى_رسالة=%s | عدد=%s | مؤشرات=%s | السبب=لا_توجد_قرائن_سياقية_مركبة",
                cid,
                mid,
                item["count"],
                ",".join(sorted(item["signals"])[:12]) or "none",
            )
            item.update(count=0, signals=set(), last=now)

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
        return bool(await self.console.central_scope(bot, uid)) or self.h["_is_bot_owner"](uid)

    async def authorized(self, bot, uid, cid=None, *, group_only=False, capability="execute"):
        if self.h["_is_bot_owner"](uid):
            return cid is None or cid in self.h["known_chats"]
        if cid is None or cid not in self.h["known_chats"]:
            return False
        if cid in await self.console.central_scope(bot, uid):
            return True
        if not await self.console.may(bot, uid, cid, capability):
            return False
        if capability in ("live", "details", "execute", "decide"):
            return True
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
        checkpoint_started = time.perf_counter()
        self.console.dirty = True
        self.records.request(bot)
        if not self.h["save_state"](sync=True):
            self.h["logger"].warning("protection_checkpoint result=local_failed")
            return False
        self.h["logger"].debug("protection_local_checkpoint duration_ms=%.1f", (time.perf_counter()-checkpoint_started)*1000)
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
        if cid == self.h.get("TG_BACKUP_CHAT_ID"):
            return
        date = self.stamp(getattr(message, "date", None))
        if date is None:
            return
        key = f"{cid}:{message.message_id}"
        self.sources[key] = {
            "chat_id": cid,
            "chat_type": getattr(getattr(message, "chat", None), "type", None),
            "chat_username": getattr(getattr(message, "chat", None), "username", None),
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
        refs = media_analysis.file_refs(message)
        if refs and refs[0]["kind"] == "photo" and not semantic_analysis.free_visual_child_hold(sample.get("text", "")):
            # Runtime-only evidence references: no changes to durable backup schema.
            photos = getattr(self, "review_photos", None)
            if photos is None:
                self.review_photos = photos = OrderedDict()
            photos[key] = (sample["source_fingerprint"], refs[0]["file_id"])
            photos.move_to_end(key)
            while len(photos) > 1000:
                photos.popitem(last=False)
        self.sources.move_to_end(key)
        observations = getattr(self, "observations", None)
        if observations is not None:
            state = self.state()
            if state:
                self.sources[key]["tenant_id"] = state.get("groups", {}).get(str(cid), {}).get("tenant_id")
            changed, evicted = observations.remember(state, self.sources[key])
            if changed:
                self.observation_changed()
            if evicted and time.monotonic() - getattr(self, "_observation_capacity_log_at", 0) >= 60:
                self._observation_capacity_log_at = time.monotonic()
                self.trace("observation_capacity", cid, result="oldest_proofs_evicted", count=evicted)
        profile = adaptive.features(sample.get("text", ""))
        indexed_sample = copy.deepcopy(sample)
        # Keep only text and Telegram-safe fingerprints; never download media.
        indexed_sample["text"] = indexed_sample.get("text", "")[:4096]
        indexed_sample["sender_kind"] = (
            "channel"
            if sender
            else ("bot" if getattr(user, "is_bot", False) else "user")
        )
        indexed_sample["sender_chat_id"] = sender.id if sender else None
        record = {
            "source": copy.deepcopy(self.sources[key]),
            "sample": indexed_sample,
            "received_at": time.time(),
            "topics": sorted(set(profile.get("categories", ())) | set(profile.get("signals", ()))),
        }
        old = self.security_index.pop(key, None)
        if old:
            self._unindex_security_record(key, old)
        self.security_index[key] = record
        self.security_exact.setdefault(sample.get("exact_fingerprint", ""), set()).add(key)
        for topic in record["topics"]:
            self.security_topics.setdefault(topic, set()).add(key)
        self._expire_security_index()
        self._schedule_security_expiry()
        while len(self.sources) > SECURITY_INDEX_LIMIT:
            self.sources.popitem(last=False)

    def observation_changed(self, *, urgent=False):
        # Reuse the existing save/checkpoint scheduler, not a Telegram upload
        # per message. Edits invalidate a routing proof in the next local save.
        handle = getattr(self, "_observation_save_handle", None)
        if urgent:
            if handle:
                handle.cancel()
            self._observation_save_handle = None
            self.h["save_state"](sync=False)
        elif handle is None:
            def flush():
                self._observation_save_handle = None
                self.h["save_state"](sync=False)
            try:
                self._observation_save_handle = asyncio.get_running_loop().call_later(15, flush)
            except RuntimeError:
                flush()

    def observed_matches(self, state, uid, proof):
        index = getattr(self, "observations", None)
        return index.matching(state, uid, proof, self.generation) if index is not None else {}

    def observe_coded_campaign(self, sample, cid, uid, sender_id=None):
        if not adaptive.coded_ad_pattern(sample.get("text", "")):
            return False
        signature = adaptive.campaign_signature(sample.get("text", ""))
        if not signature:
            return False
        now = time.monotonic()
        identity = f"user:{uid}" if uid else f"sender:{sender_id or 0}"
        record = self.campaign_patterns.get(signature)
        if not record or now - record["first"] > 600:
            record = {"first": now, "count": 0, "actors": set(), "chats": set(), "per_actor": {}}
        record["count"] += 1
        if identity in record["actors"] or len(record["actors"]) < 32:
            record["actors"].add(identity)
            record["per_actor"][identity] = record["per_actor"].get(identity, 0) + 1
        if cid in record["chats"] or len(record["chats"]) < 64:
            record["chats"].add(cid)
        self.campaign_patterns[signature] = record
        self.campaign_patterns.move_to_end(signature)
        while self.campaign_patterns and (
            len(self.campaign_patterns) > 2048
            or now - next(iter(self.campaign_patterns.values()))["first"] > 600
        ):
            self.campaign_patterns.popitem(last=False)
        same_actor_repeat = any(value >= 3 for value in record["per_actor"].values())
        cross_actor_repeat = len(record["actors"]) >= 3 or (
            len(record["chats"]) >= 2 and len(record["actors"]) >= 2
        )
        return same_actor_repeat or cross_actor_repeat

    @staticmethod
    def _behavior_signature(sample):
        text = sample.get("analysis_text") or sample.get("text", "")
        value = adaptive.normalized(text)
        value = re.sub(r"\d+", "#", value)
        # Preserve symbols (including emoji) while ignoring spacing and
        # decorative punctuation. This is language agnostic and URL-free.
        symbols = "".join(
            ch for ch in unicodedata.normalize("NFKC", text)
            if unicodedata.category(ch) in ("So", "Sk")
        )[:64]
        compacted = "".join(ch for ch in value if ch.isalnum() or ch == "#")
        attachments = "|".join(sorted(sample.get("attachments", ())))
        if not text.strip() and not symbols and not attachments:
            return ""
        return hashlib.sha256(
            json_bytes(["behavior-v1", compacted, symbols, attachments])
        ).hexdigest(), compacted + " " + symbols + " " + attachments

    @staticmethod
    def _simhash64(value):
        compacted = " ".join(value.split())
        if len(compacted) < 12:
            return None
        grams = {compacted[i:i + 3] for i in range(len(compacted) - 2)}
        if not grams:
            return None
        bits = [0] * 64
        for gram in grams:
            digest = hashlib.blake2b(gram.encode("utf-8"), digest_size=8).digest()
            number = int.from_bytes(digest, "big")
            for bit in range(64):
                bits[bit] += 1 if number & (1 << bit) else -1
        return sum((1 << bit) for bit, value in enumerate(bits) if value >= 0)

    def _behavior_pattern(self, exact, simhash):
        if exact in self.behavior_patterns:
            return exact
        if simhash is None:
            return exact
        candidates = set()
        for shift in (0, 16, 32, 48):
            candidates.update(self.behavior_bands.get((shift, (simhash >> shift) & 0xFFFF), ()))
        best, distance = None, 65
        for key in candidates:
            record = self.behavior_patterns.get(key)
            if not record or record.get("simhash") is None:
                continue
            delta = (simhash ^ record["simhash"]).bit_count()
            if delta < distance:
                best, distance = key, delta
        return best if best is not None and distance <= 8 else exact

    def _behavior_prune(self, now):
        cutoff = now - 24 * 60 * 60
        while self.behavior_events:
            key, event = next(iter(self.behavior_events.items()))
            if event["at"] >= cutoff and len(self.behavior_events) <= 4096:
                break
            self.behavior_events.pop(key, None)
            pattern = self.behavior_patterns.get(event["pattern"])
            if pattern:
                pattern["events"] = [e for e in pattern["events"] if e["key"] != key]
                self.behavior_pattern_event_count = max(0, self.behavior_pattern_event_count - 1)
                if not pattern["events"]:
                    self.behavior_patterns.pop(event["pattern"], None)
                    simhash = pattern.get("simhash")
                    if simhash is not None:
                        for shift in (0, 16, 32, 48):
                            bucket = self.behavior_bands.get((shift, (simhash >> shift) & 0xFFFF))
                            if bucket:
                                bucket.discard(event["pattern"])
                                if not bucket:
                                    self.behavior_bands.pop((shift, (simhash >> shift) & 0xFFFF), None)
            actor_events = self.behavior_actor_events.get(event["uid"])
            if actor_events:
                self.behavior_actor_events[event["uid"]] = [
                    item for item in actor_events if item != key
                ]
                if not self.behavior_actor_events[event["uid"]]:
                    self.behavior_actor_events.pop(event["uid"], None)
        while len(self.behavior_patterns) > 2048:
            oldest, pattern = self.behavior_patterns.popitem(last=False)
            self.behavior_pattern_event_count = max(
                0, self.behavior_pattern_event_count - len(pattern["events"])
            )
            simhash = pattern.get("simhash")
            if simhash is not None:
                for shift in (0, 16, 32, 48):
                    bucket_key = (shift, (simhash >> shift) & 0xFFFF)
                    bucket = self.behavior_bands.get(bucket_key)
                    if bucket:
                        bucket.discard(oldest)
                        if not bucket:
                            self.behavior_bands.pop(bucket_key, None)
            for event in pattern["events"]:
                self.behavior_events.pop(event["key"], None)

    @staticmethod
    def _promotional_context(sample):
        text = sample.get("analysis_text") or sample.get("text", "")
        text = re.sub(r"https?://\S+|[@＠][A-Za-z0-9_]+|(?<!\d)(?:\+?\d[\s().-]*){9,15}(?!\d)", " ", text)
        text = adaptive.normalized(text)
        compacted = text.replace(" ", "")
        profile = adaptive.features(text)
        if profile.get("protected") or set(profile.get("signals", ())) & {"warning", "question"}:
            return False
        if set(profile.get("signals", ())) & {
            "offer", "sale", "promotion", "low_price", "income", "price"
        }:
            return True
        markers = (
            # Generic commercial language in common message languages.
            "للبيع", "عرض", "خصم", "بيع", "شراء",
            "sale", "offer", "price", "buy", "sell",
            "продам", "продажа", "цена", "скидка", "купить",
            "出售", "优惠", "价格", "特价", "购买", "促销",
        )
        if any(adaptive.normalized(marker).replace(" ", "") in compacted for marker in markers):
            return True
        return False  # A contact channel or an attachment alone is not an ad.

    def observe_behavior(self, sample, cid, uid, mid, *, now=None):
        """Classify repeated delivery patterns without a language dependency."""
        now = time.time() if now is None else now
        if adaptive.features(sample.get("analysis_text") or sample.get("text", "")).get("protected"):
            return None
        self._behavior_prune(now)
        signature_data = self._behavior_signature(sample)
        if not uid or not signature_data:
            return None
        exact, body = signature_data
        simhash = self._simhash64(body)
        pattern_key = self._behavior_pattern(exact, simhash)
        pattern = self.behavior_patterns.get(pattern_key)
        if not pattern:
            pattern = {"simhash": simhash, "events": []}
            self.behavior_patterns[pattern_key] = pattern
            if simhash is not None:
                for shift in (0, 16, 32, 48):
                    self.behavior_bands.setdefault(
                        (shift, (simhash >> shift) & 0xFFFF), set()
                    ).add(pattern_key)
        else:
            self.behavior_patterns.move_to_end(pattern_key)
        key = f"{cid}:{mid}"
        event = {
            "key": key, "at": now, "cid": cid, "uid": uid,
            "mid": mid, "pattern": pattern_key,
            "promotion": self._promotional_context(sample),
            "coded_promotion": bool(
                sample.get("coded_ad_pattern")
                or adaptive.coded_ad_pattern(
                    sample.get("analysis_text") or sample.get("text", "")
                )
            ),
            "symbolic": bool(
                not adaptive.normalized(sample.get("analysis_text") or sample.get("text", ""))
                and any(unicodedata.category(ch) in ("So", "Sk")
                        for ch in (sample.get("analysis_text") or sample.get("text", "")))
            ),
        }
        if key in self.behavior_events:
            return None
        self.behavior_events[key] = event
        pattern["events"].append(event)
        if len(pattern["events"]) > 32:
            removed = pattern["events"].pop(0)
            self.behavior_events.pop(removed["key"], None)
            self.behavior_pattern_event_count = max(0, self.behavior_pattern_event_count - 1)
        self.behavior_pattern_event_count += 1
        actor_events = self.behavior_actor_events.setdefault(uid, [])
        actor_events.append(key)
        if len(actor_events) > 32:
            actor_events[:] = actor_events[-32:]
        self.behavior_actor_events.move_to_end(uid)
        while len(self.behavior_actor_events) > 2048:
            self.behavior_actor_events.popitem(last=False)
        self._behavior_prune(now)

        same_actor = [e for e in pattern["events"] if e["uid"] == uid and e["cid"] == cid]
        actor_recent = [
            self.behavior_events[eid] for eid in self.behavior_actor_events.get(uid, ())
            if eid in self.behavior_events and self.behavior_events[eid]["cid"] == cid
        ]
        fast = [e for e in actor_recent if now - e["at"] <= 30]
        matching_fast = [
            e for e in fast if e["pattern"] == pattern_key
        ]
        fast_promotions = sum(bool(e["promotion"]) for e in fast)
        fast_symbols = sum(bool(e["symbolic"]) for e in fast)
        campaign_actors = {e["uid"] for e in pattern["events"]}
        campaign_chats = {e["cid"] for e in pattern["events"]}
        campaign_evidence = sum(
            bool(e.get("promotion") or e.get("coded_promotion"))
            for e in pattern["events"]
        )
        reason = None
        related = []
        if len(fast) >= 7 and (
            len(matching_fast) >= 4 or fast_promotions >= 4 or fast_symbols >= 10
        ):
            reason = "language_neutral_fast_flood"
            related = [e["key"] for e in fast if e["key"] != key]
        elif len(same_actor) >= 2 and all(e["promotion"] for e in same_actor[-2:]):
            reason = "repeated_promotional_ad_24h"
        elif len(same_actor) >= 7 and sum(now-e["at"] <= 120 for e in same_actor) >= 7:
            reason = "language_neutral_repeated_flood_24h"
            related = [e["key"] for e in same_actor[:-1]]
        elif (
            len(campaign_actors) >= 3
            and len(campaign_chats) >= 2
            and campaign_evidence >= 2
        ):
            reason = "cross_group_multiactor_campaign_flood"
            related = [e["key"] for e in pattern["events"] if e["key"] != key]
        elif len(campaign_actors) >= 5 and campaign_evidence >= 2:
            reason = "multiactor_campaign_flood"
            related = [e["key"] for e in pattern["events"] if e["key"] != key]
        if not reason:
            return None
        return {
            "reason": reason,
            "pattern": pattern_key,
            "related": related[:31],
            "cross_group": reason == "cross_group_multiactor_campaign_flood",
        }

    def _r2_exempt(self, uid):
        return (self.h["_is_bot_owner"](uid) or self.h["_admin_delegates"]().get(str(uid), {}).get("active") is True
                or self.h["global_settings"].get("protection_access", {}).get(str(uid), {}).get("active") is True)

    async def _trusted_source_status(self, bot, cid, user, sender):
        """Return trusted / ordinary / unverifiable before content enters analysis."""
        if not user:
            # Anonymous-as-group messages can only be attributed to the group;
            # other sender chats do not provide a member identity to restrict.
            return True if sender and sender.id == cid else None
        if self._r2_exempt(user.id):
            return True
        if getattr(user, "id", None) == getattr(bot, "id", None):
            return True
        try:
            member = await bot.get_chat_member(cid, user.id)
        except Exception:
            return None
        if getattr(getattr(member, "user", None), "is_bot", False) and (
            getattr(member.user, "id", None) == getattr(bot, "id", None)
        ):
            return True
        if getattr(member, "status", None) in ("creator", "administrator", "owner"):
            return True
        if getattr(member, "status", None) in ("member", "restricted"):
            return False
        return None

    async def _cleanup_behavior_related(self, bot, incident, behavior):
        """Delete indexed campaign copies only under each group's live policy."""
        if not behavior or not incident.get("results", {}).get("restrict"):
            return
        state = self.state()
        if not state or self.h["_release_locked"]():
            return
        current_cid = incident["chat_id"]
        current_uid = incident["user_id"]
        excluded = set(state.get("cross_group_excluded", ()))
        excluded.update(state.get("central_excluded", ()))
        for event_key in behavior.get("related", ()):
            if event_key in self.behavior_action_claims:
                continue
            event = self.behavior_events.get(event_key)
            if not event:
                continue
            cid, uid, mid = event["cid"], event["uid"], event["mid"]
            if self.mode(cid) != "ENFORCE" or cid not in self.armed:
                continue
            if cid != current_cid:
                group = state.get("groups", {}).get(str(cid), {})
                if (
                    not behavior.get("cross_group")
                    or not state.get("cross_group_cleanup_enabled")
                    or group.get("cross_group_cleanup") is not True
                    or str(cid) in excluded
                ):
                    continue
            source = self.sources.get(f"{cid}:{mid}")
            indexed = self.security_index.get(f"{cid}:{mid}")
            if not source or not indexed or source.get("proof") != indexed["source"].get("proof"):
                continue
            if (uid == current_uid and source.get("proof") == incident.get("proof")
                    and self.cross_group_parent_valid(state, incident, cid, uid, source["proof"])):
                continue  # exact same-account copies belong to the common journaled sweep
            self.behavior_action_claims[event_key] = time.monotonic()
            while len(self.behavior_action_claims) > 4096:
                self.behavior_action_claims.popitem(last=False)
            if cid == current_cid and uid == current_uid:
                # The current incident has already verified the full restriction
                # for this sender. Delete only the sender's indexed burst copies;
                # a second restriction request would add no safety and can race
                # Telegram's permission reconciliation.
                child = copy.deepcopy(incident)
                child["message_id"] = mid
                child["proof"] = source["proof"]
                child["source"] = copy.deepcopy(source)
                if not self.execution_enabled(child, self.generation):
                    continue
                started = time.perf_counter()
                async def guard_copy():
                    fresh = self.sources.get(f"{cid}:{mid}")
                    return bool(
                        self.execution_enabled(child, self.generation)
                        and fresh
                        and fresh.get("proof") == source.get("proof")
                    )
                try:
                    ok = await self.api(
                        bot.delete_message, guard_copy,
                        chat_id=cid, message_id=mid,
                    )
                except Exception as exc:
                    ok = False
                    self.trace(
                        "action", cid, mid, operation="delete_flood_copy",
                        result="failed", reason=api_failure(exc),
                    )
                incident.setdefault("related_deletions", {})[str(mid)] = bool(ok)
                if ok:
                    incident.setdefault("related_deletion_at", {})[str(mid)] = time.time()
                    await self.persist(bot, wait_remote=False)
                self.trace(
                    "action", cid, mid, operation="delete_flood_copy",
                    result="confirmed" if ok else "not_confirmed",
                    duration_ms=round((time.perf_counter() - started) * 1000, 1),
                )
                continue
            child = self.incident(
                cid, uid, mid, indexed["sample"], kind="automatic", source=source
            )
            if child.get("decision"):
                continue
            # The bounded cluster itself is the evidence for this indexed copy;
            # never turn each member's repost into durable learned content.
            child["behavioral_policy"] = {
                "reason": behavior["reason"],
                "cross_group": behavior.get("cross_group", False),
            }
            await self.decide(
                bot, child, "violation", 0,
                verdict=Verdict("confirmed", behavior["reason"]),
            )
        await self.persist(bot, wait_remote=False)

    def _unindex_security_record(self, key, record):
        sample = record.get("sample", {})
        exact = sample.get("exact_fingerprint", "")
        if exact:
            values = self.security_exact.get(exact)
            if values:
                values.discard(key)
                if not values:
                    self.security_exact.pop(exact, None)
        for topic in record.get("topics", ()):
            values = self.security_topics.get(topic)
            if values:
                values.discard(key)
                if not values:
                    self.security_topics.pop(topic, None)

    def _expire_security_index(self, now=None):
        now = time.time() if now is None else now
        cutoff = now - SECURITY_INDEX_TTL
        while self.security_index:
            key, record = next(iter(self.security_index.items()))
            if record.get("received_at", 0) >= cutoff and len(self.security_index) <= SECURITY_INDEX_LIMIT:
                break
            self.security_index.popitem(last=False)
            self._unindex_security_record(key, record)
            self.sources.pop(key, None)
        claim_cutoff = time.monotonic() - SECURITY_INDEX_TTL
        while self.cross_action_claims:
            key, stamp = next(iter(self.cross_action_claims.items()))
            if stamp >= claim_cutoff:
                break
            self.cross_action_claims.pop(key, None)
        if not self.security_index and self.index_expiry_handle:
            self.index_expiry_handle.cancel()
            self.index_expiry_handle = None

    def _schedule_security_expiry(self):
        if self.index_expiry_handle:
            self.index_expiry_handle.cancel()
            self.index_expiry_handle = None
        if not self.security_index:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        oldest = next(iter(self.security_index.values()))
        delay = max(1.0, oldest["received_at"] + SECURITY_INDEX_TTL - time.time())
        self.index_expiry_handle = loop.call_later(
            delay, self._security_index_expired
        )

    def _security_index_expired(self):
        self.index_expiry_handle = None
        self._expire_security_index()
        self._schedule_security_expiry()

    def duplicate_group_eligible(self, state, cid):
        return bool(state and state.get("enabled") and not state.get("emergency_stop")
                    and not self.h["_release_locked"]()
                    and str(cid) not in set(state.get("central_excluded", ()))
                    and cid in self.armed and self.mode(cid) == "ENFORCE")

    def cross_group_eligible(self, state, cid):
        group = (state or {}).get("groups", {}).get(str(cid), {})
        return bool(self.duplicate_group_eligible(state, cid)
                    and state.get("cross_group_cleanup_enabled") is True
                    and str(cid) not in set(state.get("cross_group_excluded", ()))
                    and group.get("cross_group_cleanup", True) is True)

    def cross_group_parent_valid(self, state, parent, cid, uid, proof):
        if not parent or parent.get("cross_group_child") or parent.get("cancelled"):
            return False
        if parent.get("corrected_decision") or parent.get("context_resolved_by"):
            return False
        if parent.get("context_evidence"):
            return False  # A multi-message ruling is not a single exact-content ruling.
        behavior = parent.get("behavioral_policy")
        if behavior and not parent.get("manual_authorized"):
            if parent.get("results", {}).get("restrict") is not True:
                return False
            if cid != parent["chat_id"] and not behavior.get("cross_group"):
                return False
        origin = parent.get("source") or {}
        if (not uid or parent.get("user_id") != uid or origin.get("user_id") != uid
                or origin.get("sender_kind") != "user" or origin.get("proof") != proof
                or parent.get("proof") != proof):
            return False
        if self.records.is_excluded(parent["id"]) or self._r2_exempt(uid):
            return False
        closure = parent.get("administrative_closure") or {}
        if closure and closure.get("verdict") != "violation":
            return False
        confirmed = (parent.get("decision") == "violation"
                     and parent.get("decision_saved") is True
                     and parent.get("outcome_saved") is True)
        historical = (closure.get("verdict") == "violation"
                      and closure.get("phase") == "committed"
                      and closure.get("remote_confirmed") is True)
        if not (confirmed or historical):
            return False
        src = parent["chat_id"]
        if src == cid:
            if not self.duplicate_group_eligible(state, cid):
                return False
        elif not self.cross_group_eligible(state, src) or not self.cross_group_eligible(state, cid):
            return False
        groups = state["groups"]
        if "tenant_id" in origin and origin["tenant_id"] != groups.get(str(src), {}).get("tenant_id"):
            return False
        # Current centrally managed groups share one protection domain. If a
        # tenant is assigned, require an identical explicit tenant at both ends.
        return groups.get(str(src), {}).get("tenant_id") == groups.get(str(cid), {}).get("tenant_id")

    def queue_duplicate_sweep(self, bot, incident):
        active = getattr(self, "duplicate_jobs", None)
        if active is None:
            self.duplicate_jobs = active = set()
        iid = incident["id"]
        if iid in active or len(active) >= 2:
            return
        active.add(iid)
        async def run():
            try:
                await self.cross_group_cleanup(bot, incident)
            finally:
                active.discard(iid)
        self.h["_background_task"](run(), service=True)

    def resume_duplicate_jobs(self, bot):
        state = self.state() or {}
        for row in tuple(state.get("incidents", {}).values()):
            if row.get("cross_group_phase") != "pending":
                continue
            if time.time() - row.get("cross_group_pending_at", row.get("decided_at", row.get("at", time.time()))) >= SECURITY_INDEX_TTL:
                row["cross_group_phase"] = "stopped"
                self.observation_changed(urgent=True)
                continue
            if not self.duplicate_group_eligible(state, row["chat_id"]):
                continue
            self.queue_duplicate_sweep(bot, row)
            if len(getattr(self, "duplicate_jobs", ())) >= 2:
                break

    async def cross_group_cleanup(self, bot, incident):
        try:
            return await self._cross_group_cleanup(bot, incident)
        except asyncio.CancelledError:
            # The already committed pending marker survives a controlled stop.
            raise
        except Exception as exc:
            parent = (self.state() or {}).get("incidents", {}).get(incident["id"])
            if parent and parent.get("cross_group_phase") == "pending":
                parent["cross_group_errors"] = parent.get("cross_group_errors", 0) + 1
                if parent["cross_group_errors"] >= 3:
                    parent["cross_group_phase"] = "stopped"
                    await self.refresh_cross_receipts(bot, parent)
                await self.persist(bot, wait_remote=False)
            self.trace("cross_group_cleanup", incident["chat_id"], result="retry_pending", error=api_failure(exc))
            return {"scanned": 0, "cleaned": 0, "skipped": 0}

    async def _cross_group_cleanup(self, bot, incident):
        """Replay a confirmed exact duplicate by the same account, not every similar message."""
        empty = {"scanned": 0, "cleaned": 0, "skipped": 0}
        state = self.state() or {}
        parent = state.get("incidents", {}).get(incident.get("id"))
        if not parent:
            return empty
        uid, proof = parent.get("user_id"), parent.get("proof")
        if not proof or not self.cross_group_parent_valid(state, parent, parent["chat_id"], uid, proof):
            if parent.get("cross_group_phase") == "pending" and self.duplicate_group_eligible(state, parent["chat_id"]):
                parent["cross_group_phase"] = "stopped"
                await self.persist(bot, wait_remote=False)
                await self.refresh_cross_receipts(bot, parent)
            return empty
        lock_key = (uid, proof)
        lock = self.cross_sweep_locks.setdefault(lock_key, asyncio.Lock())
        self.cross_sweep_locks.move_to_end(lock_key)
        for old_key, old_lock in list(self.cross_sweep_locks.items()):
            if len(self.cross_sweep_locks) <= 256:
                break
            if old_key != lock_key and not old_lock.locked():
                self.cross_sweep_locks.pop(old_key, None)
        # Serialize overlapping scans; the later scan may include copies that
        # arrived while the first scan was processing.
        async with lock:
            self._expire_security_index()
            # The source proof is stable through media enrichment and includes
            # text, attachment IDs and links. Scan the bounded observation
            # index, not Telegram history; no arbitrary 256-candidate cutoff.
            candidates = self.observed_matches(state, uid, proof)
            candidates.update({
                key: row["source"] for key, row in self.security_index.items()
                if row.get("source", {}).get("user_id") == uid
                and row.get("source", {}).get("proof") == proof
            })
            candidates.pop(f"{parent['chat_id']}:{parent['message_id']}", None)
            keys = tuple(candidates)
            counts = dict(empty)
            attempted = False
            deferred_group = False
            for key in keys:
                counts["scanned"] += 1
                fresh = self.state() or {}
                parent = fresh.get("incidents", {}).get(incident["id"])
                record = self.security_index.get(key) or {}
                source = record.get("source") or {}
                current = self.sources.get(key) or {}
                sample = record.get("sample") or {}
                if not source:
                    index = getattr(self, "observations", None)
                    source = (index.source(fresh, key, self.generation) if index is not None else None) or {}
                    if source and (not current or current.get("proof") == proof):
                        current = copy.deepcopy(source)
                        sample = (self.incident_sample(parent) or {}) if parent else {}
                cid, mid = source.get("chat_id"), source.get("message_id")
                if (parent and cid and cid not in self.armed
                        and fresh.get("groups", {}).get(str(cid), {}).get("mode") == "ENFORCE"
                        and (cid == parent["chat_id"] or (self.cross_group_eligible(fresh, parent["chat_id"])
                            and fresh.get("groups", {}).get(str(cid), {}).get("cross_group_cleanup", True) is True
                            and fresh["groups"][str(cid)].get("tenant_id") == fresh["groups"][str(parent["chat_id"])].get("tenant_id")))
                        and str(cid) not in fresh.get("central_excluded", ())
                        and (cid == parent["chat_id"] or str(cid) not in fresh.get("cross_group_excluded", ()))):
                    deferred_group = True
                if (not parent or not cid or not mid
                        or not self.cross_group_parent_valid(fresh, parent, cid, uid, proof)
                        or source.get("sender_kind") != "user" or source.get("user_id") != uid
                        or ("tenant_id" in source and source["tenant_id"] != fresh.get("groups", {}).get(str(cid), {}).get("tenant_id"))
                        or source.get("proof") != proof or sample.get("source_fingerprint") != proof
                        or source.get("generation") != self.generation
                        or current.get("generation") != self.generation
                        or current.get("proof") != proof or current.get("user_id") != uid
                        or current.get("sender_kind") != "user"
                        or not isinstance(source.get("date"), (int, float))
                        or time.time() - source["date"] >= SECURITY_INDEX_TTL):
                    counts["skipped"] += 1
                    continue
                base = self.incident_id(cid, mid)
                existing = fresh.get("incidents", {}).get(fresh.get("message_incidents", {}).get(base, base), {})
                same_child = (existing.get("cross_group_parent") == parent["id"] and existing.get("proof") == proof)
                resume_child = (same_child and existing.get("decision") == "violation"
                                and existing.get("decision_saved") is True
                                and not existing.get("cancelled") and not existing.get("corrected_decision")
                                and not existing.get("administrative_closure") and not existing.get("context_resolved_by")
                                and not existing.get("duplicate_resume_attempted")
                                and not self.records.is_excluded(existing["id"])
                                and not self.review_complete(existing))
                if not resume_child and (existing.get("decision") or existing.get("corrected_decision")
                        or existing.get("context_resolved_by") or existing.get("administrative_closure")):
                    if same_child:
                        self.record_duplicate_outcome(parent, existing)
                    counts["skipped"] += 1
                    continue
                claim = (cid, mid, proof)
                if claim in self.cross_action_claims and not resume_child:
                    counts["skipped"] += 1
                    continue
                # Use the current policy and knowledge for this destination.
                # A human reference without a linked model is also enforceable.
                behavior = parent.get("behavioral_policy") if not parent.get("manual_authorized") else None
                verdict = classify(sample, fresh.get("models", {}), cid, False, self.knowledge())
                corrected = bool(behavior and (adaptive.positive_match(sample, adaptive.features(sample.get("analysis_text") or sample.get("text", "")), self.knowledge().get("entries", {}))
                    or auto_knowledge_match(sample, adaptive.features(sample.get("analysis_text") or sample.get("text", "")), self.knowledge(), correction_only=True)))
                if behavior and not corrected and verdict.reason not in ("protective discussion context", "archived pattern requires verified recall", "archived correction requires review"):
                    verdict = Verdict("confirmed", behavior["reason"])
                elif verdict.level != "confirmed" or not (verdict.model or verdict.human_entry_id):
                    counts["skipped"] += 1
                    continue
                self.sources[key] = copy.deepcopy(current)
                self.sources.move_to_end(key)
                while len(self.sources) > SECURITY_INDEX_LIMIT:
                    self.sources.popitem(last=False)
                self.cross_action_claims[claim] = time.monotonic()
                self.cross_action_claims.move_to_end(claim)
                child = existing if resume_child else self.incident(cid, uid, mid, copy.deepcopy(sample),
                                      kind="cross_group", source=copy.deepcopy(source))
                if resume_child:
                    child["duplicate_resume_attempted"] = True
                child["cross_group_child"] = True
                child["cross_group_parent"] = parent["id"]
                if behavior:
                    child["behavioral_policy"] = {"reason": behavior["reason"], "cross_group": behavior.get("cross_group", False)}
                if verdict.human_entry_id:
                    child["human_knowledge_id"] = verdict.human_entry_id
                try:
                    attempted = True
                    if resume_child:
                        await self.decide(bot, child, "violation", 0, verdict=verdict, retry_partial=True)
                    else:
                        await self.decide(bot, child, "violation", 0, verdict=verdict)
                except Exception as exc:
                    self.cross_action_claims.pop(claim, None)
                    self.trace("cross_group_cleanup", cid, mid, result="failed", error=api_failure(exc))
                self.record_duplicate_outcome(parent, child)
                if child.get("results", {}).get("delete") is True:
                    counts["cleaned"] += 1
                else:
                    counts["skipped"] += 1
                if not child.get("decision"):
                    self.cross_action_claims.pop(claim, None)
                self.queue_review_refresh(bot, child)
                await asyncio.sleep(0)
            canonical = (self.state() or {}).get("incidents", {}).get(incident["id"])
            if canonical is not None:
                valid = self.cross_group_parent_valid(self.state(), canonical, canonical["chat_id"], uid, proof)
                canonical["cross_group_phase"] = ("pending" if self.h["_release_locked"]() or (deferred_group and valid)
                                                   else "complete" if valid else "stopped")
                await self.persist(bot, wait_remote=False)
                if canonical["cross_group_phase"] != "pending":
                    await self.refresh_cross_receipts(bot, canonical)
            if attempted:
                self.h["_request_remote_checkpoint"]()
            self.trace("cross_group_cleanup", incident["chat_id"], incident["message_id"], **counts)
            return counts

    @staticmethod
    def record_duplicate_outcome(parent, child):
        # Compact per-copy keys make resumed sweeps idempotent.
        seen = parent.setdefault("cross_group_outcomes", {})
        iid, cid = child["id"], str(child["chat_id"])
        result = child.get("results") or {}
        saved = child.get("outcome_saved") is not False
        new = [int(saved and result.get("delete") is True), int(saved and result.get("restrict") is True)]
        old = seen.get(iid)
        row = parent.setdefault("cross_group_results", {}).setdefault(cid, {"attempted": 0, "delete": 0, "restrict": 0})
        if old is None:
            row["attempted"] += 1
            old = [0, 0]
        row["delete"] += new[0] - old[0]
        row["restrict"] += new[1] - old[1]
        seen[iid] = new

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
        if kind == "user":
            user = getattr(origin, "sender_user", None)
            if user:
                for key, source in self.observed_matches(state, user.id, sample["source_fingerprint"]).items():
                    candidates.setdefault(key, source)
        for request in state.get("incidents", {}).values() if state else []:
            source = request.get("source")
            if source and source.get("chat_id") and source.get("message_id"):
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
        if len(matches) != 1:
            return None
        source = matches[0]
        if source.get("restored_observation"):
            self.sources[f"{source['chat_id']}:{source['message_id']}"] = source
        return source

    def resolve_duplicate_forward(self, message, sample, authorized_groups):
        """A verified user origin can target observed identical copies, not an invented original."""
        origin = getattr(message, "forward_origin", None)
        user = getattr(origin, "sender_user", None)
        if getattr(origin, "type", None) != "user" or not user:
            return None
        state = self.state() or {}
        matches = self.observed_matches(state, user.id, sample["source_fingerprint"])
        for key, source in self.sources.items():
            if (source.get("user_id") == user.id and source.get("proof") == sample["source_fingerprint"]
                    and source.get("generation") == self.generation and source.get("sender_kind") == "user"):
                matches[key] = source
        eligible = [source for key, source in matches.items()
                    if source["chat_id"] in authorized_groups
                    and self.duplicate_group_eligible(state, source["chat_id"])
                    and time.time() - source.get("date", 0) < SECURITY_INDEX_TTL
                    and (key not in self.sources or self.sources[key].get("proof") == source["proof"])]
        domains = {state["groups"][str(source["chat_id"])].get("tenant_id") for source in eligible}
        if not eligible or len(domains) != 1:
            return None
        # This is an explicitly labelled observed copy, not a claim about the forward's origin.
        eligible.sort(key=lambda source: (source["chat_id"], source["message_id"]))
        for source in eligible:
            base = self.incident_id(source["chat_id"], source["message_id"])
            row = state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base), {})
            if row.get("decision") or row.get("corrected_decision") or row.get("administrative_closure"):
                continue
            source = dict(source, matched_copy=True, sender_name=getattr(user, "full_name", None) or source.get("sender_name"))
            self.sources[f"{source['chat_id']}:{source['message_id']}"] = source
            return source
        return None

    def incident(self, cid, uid, mid, sample, *, kind, source=None):
        state = self.initialized()
        indexed = self.security_index.get(f"{cid}:{mid}", {})
        enriched = indexed.get("sample", {})
        if (enriched.get("media_analysis_status") in ("analyzed", "partial")
                and not sample.get("analysis_text")
                and enriched.get("source_fingerprint") == sample.get("source_fingerprint")):
            sample = copy.deepcopy(enriched)
        records = state.setdefault("incidents", {})
        base = self.incident_id(cid, mid)
        iid = state.get("message_incidents", {}).get(base, base)
        current = records.get(iid)
        proof = sample.get("source_fingerprint", sample["fingerprint"])
        if current and (current.get("decision") or current.get("context_resolved_by")):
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
        if sample.get("context_evidence"):
            current["context_evidence"] = copy.deepcopy(sample["context_evidence"])
            current.setdefault("context_delete_results", {}).update({
                str(piece["message_id"]): current.get("context_delete_results", {}).get(str(piece["message_id"]), False)
                for piece in sample["context_evidence"] if piece["message_id"] != mid})
        # A forward changes delivery metadata, never the original sender identity.
        if source:
            current["sender_kind"] = source["sender_kind"]
        current["kind"] = kind
        evidence = getattr(self, "review_photos", {}).get(f"{cid}:{mid}")
        if evidence and evidence[0] == proof:
            current["review_photo_id"] = evidence[1]
        current["review_evidence"] = {"text": sample.get("text", "")[:8192], "attachments": list(sample.get("attachments", [])), "analysis_text": sample.get("analysis_text", "")[:2048]}
        self.compact_samples()
        return current

    def learn_exact(self, sample, cid, actor, *, trusted=False):
        if self.mode(cid) == "OFF":
            return None
        if not sample.get("text") and not sample.get("attachments"):
            return None
        state = self.initialized()
        exact = sample.get("exact_fingerprint")
        learned_fp = learning_fingerprint(sample)
        if not exact:
            return None
        key = next(
            (
                key
                for key, model in state["models"].items()
                if model.get("learned_fingerprint") == learned_fp
                or model.get("exact_fingerprint") == exact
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
                "learned_fingerprint": learned_fp,
                "campaign_signature": adaptive.campaign_signature(
                    sample.get("analysis_text") or sample.get("text", "")
                ),
                "enabled": True,
                "approved_by": None,
                "reported_by": actor,
                "history": [],
                "submissions": [],
            }
            state["models"][key] = model
        if not model.get("blocked_learning"):
            model["learned_fingerprint"] = learned_fp
            model["template_fingerprint"] = learning_template_fingerprint(sample)
            model["campaign_signature"] = adaptive.campaign_signature(
                sample.get("analysis_text") or sample.get("text", "")
            )
            model.setdefault("exact_chats", {}).setdefault(
                str(cid),
                {
                    "enabled": True,
                    "actor_id": actor,
                    "at": time.time(),
                },
            )
            if trusted:
                model["human_confirmed_exact"] = True
                model["human_confirmed_by"] = actor
                model.setdefault("human_confirmed_at", time.time())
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
        self._durable_knowledge_index_key = None
        return key

    def compact_samples(self):
        records = self.state().get("incidents", {})
        for request in records.values():
            if request.get("decision") == "violation" and request.get("model"):
                model = self.state()["models"].get(request["model"], {})
                sample = request.get("sample")
                if sample and model.get("source_fingerprint") == request.get("proof"):
                    request["sample_ref"] = request["model"]
                    request.pop("sample", None)
        bodies = [request for request in records.values() if request.get("sample")]
        completed = [request for request in bodies if not incident_pending(request)]
        for request in completed[:-300]:
            request.pop("sample", None)
            request["sample_expired"] = True

    def incident_sample(self, incident):
        sample = incident.get("sample") or (self.state()["models"].get(
            incident.get("sample_ref")
        ) or self.records.cached("models", incident.get("sample_ref")))
        if not sample:
            return None
        sample = copy.deepcopy(sample)
        sample["source_fingerprint"] = incident["proof"]
        return sample

    async def decide(
        self, bot, incident, decision, actor, *, verdict=None, retry_partial=False, channel="telegram"
    ):
        if actor and not incident.get("explicit_x") and decision in ("safe", "violation") and self.historical_source_missing(incident) and self.historical_eligible(incident, actor):
            self.trace("historical_decision", incident["chat_id"], incident["message_id"], result="started", actor=actor)
            count, reason = await self.close_historical_batch(bot, actor, [(incident["id"], incident["proof"])], verdict=decision, channel=channel)
            self.trace("historical_decision", incident["chat_id"], incident["message_id"], result=reason, actor=actor)
            return bool(count)
        if len(self.initialized()["models"]) >= MAX_MODELS-1 or len(self.knowledge()["entries"]) >= MAX_KNOWLEDGE_ENTRIES-1:
            await self.records.archive(bot, exclude={incident["id"]})
        deferred = self.h.get("_REMOTE_CHECKPOINT_DEFERRED")
        if deferred is None:
            try:
                return await self._decide(
                    bot, incident, decision, actor, verdict=verdict, retry_partial=retry_partial, channel=channel,
                )
            finally:
                self.schedule_auto_archive(bot)
        reason = self.h.get("_REMOTE_CHECKPOINT_REASON")
        reason_token = reason.set("protection") if reason is not None else None
        token = deferred.set(True)
        try:
            return await self._decide(
                bot,
                incident,
                decision,
                actor,
                verdict=verdict,
                retry_partial=retry_partial,
                channel=channel,
            )
        finally:
            deferred.reset(token)
            if not deferred.get():
                self.h["_request_remote_checkpoint"]()
            if reason is not None:
                reason.reset(reason_token)
            if not deferred.get():
                self.schedule_auto_archive(bot)

    async def _decide(
        self, bot, incident, decision, actor, *, verdict=None, retry_partial=False, channel="telegram"
    ):
        started = time.perf_counter()
        iid, cid = incident["id"], incident["chat_id"]
        expected_proof = incident["proof"]
        lock = self.decision_locks.setdefault(iid, asyncio.Lock())
        async with lock:
            # A waiting callback must use the canonical, freshly saved record.
            incident = (self.state() or {}).get("incidents", {}).get(iid)
            if not incident or self.records.is_excluded(iid) or incident.get("proof") != expected_proof:
                self.trace("decision_blocked", cid, result="missing_excluded_or_proof_changed")
                return False
            if incident.get("context_resolved_by") or (incident.get("administrative_closure") or {}).get("remote_confirmed") is True:
                self.trace("decision_blocked", cid, incident["message_id"], result="previously_resolved")
                return False
            if departed_case_closed(incident):
                return False
            prior_decision = incident.get("decision")
            results = incident.setdefault("results", {})
            required_results = ["delete", "restrict", "knowledge"]
            if incident.get("command_message_id") or incident.get("command_message_ids"):
                required_results.append("command")
            retryable = (
                (bool(actor) or (incident.get("cross_group_child") and incident.get("duplicate_resume_attempted")
                    and decision == "violation" and self.cross_group_parent_valid(
                        self.state(), (self.state() or {}).get("incidents", {}).get(incident.get("cross_group_parent")),
                        cid, incident.get("user_id"), incident.get("proof"))))
                and retry_partial and prior_decision == decision
                and not incident.get("cancelled")
                and incident.get("corrected_decision") != "safe"
                and incident.get("status") not in ("safe_no_action", "protected_account_no_action")
                and (incident.get("outcome_saved") is False
                     or (decision == "violation"
                         and (any(results.get(key) is not True for key in required_results)
                              or any(value is not True for value in incident.get("context_delete_results", {}).values()))))
            )
            if (
                (incident.get("decision") and not retryable)
                or self.h["_release_locked"]()
                or self.mode(cid) == "OFF"
            ):
                return False
            if (
                actor
                and not await self.authorized(bot, actor, cid, group_only=True, capability="execute" if retryable else "decide")
            ):
                return False
            if (
                (incident.get("decision") and not retryable)
                or self.mode(cid) == "OFF"
                or incident["proof"] != expected_proof
                or (self.state() or {}).get("incidents", {}).get(iid) is not incident
                or incident.get("context_resolved_by")
            ):
                return False
            sample = self.incident_sample(incident)
            if decision == "violation" and not sample:
                incident["status"] = "source_capture_required"
                return False
            if decision == "violation" and incident.get("user_id") and self._r2_exempt(incident["user_id"]):
                incident["status"] = "protected_account_no_action"
                return False
            if decision == "violation" and incident.get("user_id") and actor:
                try:
                    target = await bot.get_chat_member(cid, incident["user_id"])
                except Exception as exc:
                    target = None
                    incident["target_member_lookup_error"] = api_failure(exc)
                    incident["target_member_lookup_diagnostic"] = api_diagnostic(exc)
                    self.trace(
                        "permissions_unavailable",
                        cid,
                        incident["message_id"],
                        source="get_chat_member_target",
                        reason=incident["target_member_lookup_diagnostic"],
                    )
                if self._r2_exempt(incident["user_id"]):
                    incident["status"] = "protected_account_no_action"
                    return False
                if target and target.status not in (
                    "member",
                    "restricted",
                    "left",
                    "kicked", "creator", "administrator", "owner",
                ):
                    incident["status"] = "protected_account_no_action"
                    return False
            if (
                (incident.get("decision") and not retryable)
                or self.mode(cid) == "OFF"
                or incident["proof"] != expected_proof
                or (self.state() or {}).get("incidents", {}).get(iid) is not incident
                or incident.get("context_resolved_by")
            ):
                return False
            current = self.sources.get(f"{cid}:{incident['message_id']}")
            if current and current["proof"] == incident["proof"]:
                incident["source"] = copy.deepcopy(current)
            claim_fields = ("decision", "actor_id", "decided_at", "status", "claim_generation",
                            "mode_at_decision", "manual_authorized", "actor_name", "decision_saved", "outcome_saved",
                            "execution_actor_id", "execution_actor_name", "decision_channel")
            prior_claim = {key: copy.deepcopy(incident[key]) for key in claim_fields if key in incident}
            names = self.h.get("known_chats_admins", {}).get(cid, {})
            verified_name = self.actor_name(actor) if actor in (1543083749, 7300565709) else names.get(actor, names.get(str(actor))) if actor else None
            if not retryable:
                incident.update(
                    decision=decision,
                    actor_id=actor,
                    decided_at=time.time(),
                    status="processing",
                    claim_generation=self.generation,
                    mode_at_decision=self.mode(cid),
                    manual_authorized=bool(actor),
                    actor_name=(verified_name if isinstance(verified_name, str) and verified_name.strip()
                                else self.actor_name(actor) if actor is not None else None),
                )
            else:
                incident.update(status="processing", claim_generation=self.generation,
                                execution_actor_id=actor,
                                execution_actor_name=(verified_name if isinstance(verified_name, str) and verified_name.strip()
                                                      else self.actor_name(actor) if actor is not None else None))
            incident.update(decision_saved=True, outcome_saved=False, decision_channel=channel if actor else "automatic")
            for name in ("delete", "restrict", "command", "knowledge"):
                results.setdefault(name, None)
            if retryable and incident.get("command_message_id"):
                command_ids = incident.setdefault(
                    "command_message_ids", [incident["command_message_id"]]
                )
                if incident["command_message_id"] not in command_ids:
                    command_ids.append(incident["command_message_id"])
            try:
                claim_saved = await self.persist(bot, wait_remote=False)
            except Exception as exc:
                self.trace("decision_checkpoint", cid, incident["message_id"], result="failed", error=api_failure(exc))
                claim_saved = False
            if not claim_saved:
                # No action/learning preceded this save: release an unsaved claim.
                for key in claim_fields:
                    incident.pop(key, None)
                incident.update(prior_claim)
                return False
            if not self.execution_enabled(incident, incident["claim_generation"]):
                incident["status"] = "cancelled_no_action"
            elif decision == "safe":
                if not retryable:
                    results["knowledge"] = (
                        self.learn_context(incident, "safe", actor) if sample else False
                    )
                incident["status"] = "safe_no_action"
            elif incident.get("actor_id") and incident.get("manual_authorized") is True:
                # A persisted explicit moderator decision is authority to act;
                # it must not first create a punitive learning rule.
                action_verdict = verdict or Verdict("confirmed", "authorized moderator report", incident.get("model") or "")
                can_execute = await self.authorized(bot, actor, cid, capability="execute")
                try:
                    if can_execute:
                        await self.execute_verified(bot, incident, action_verdict)
                    else:
                        incident["status"] = "approved_pending_execution"
                except Exception as exc:
                    incident.update(status="action_uncertain", failure_reason=api_failure(exc))
                verified = self.moderator_actions_verified(incident)
                incident["review_escalation_required"] = not verified
                # An authorized human's *persisted* content verdict is evidence
                # for learning even when a prior moderator deleted the message or
                # the sender left before Telegram could restrict them. Never
                # represent failed enforcement as completed enforcement.
                if results.get("knowledge") is not True and sample and incident.get("manual_authorized") is True:
                    try:
                        if await self.persist(bot, wait_remote=False):
                            learned = self.learn_exact(sample, cid, incident["actor_id"], trusted=True)
                            if learned:
                                incident["model"] = learned
                                results["knowledge"] = bool(self.learn_context(incident, "violation", incident["actor_id"]))
                            else:
                                results["knowledge"] = False
                    except Exception as exc:
                        results["knowledge"] = False
                        incident["learning_checkpoint_error"] = api_failure(exc)
            else:
                # A moderator's explicit /x decision is content-level evidence,
                # even when the incident was first discovered by the bounded
                # flood detector. Persist its exact trusted fingerprint too;
                # otherwise the behavioral-only branch would silently skip
                # learn_exact and the same foreign-language ad could recur.
                behavioral = bool(incident.get("behavioral_policy")) and not actor
                if behavioral:
                    # This is a bounded behavioral decision, not a semantic
                    # knowledge rule. Never promote generic repetition into a
                    # permanent content-blocking sample.
                    results["knowledge"] = True
                    incident["knowledge_source"] = "bounded_behavior_window"
                else:
                    # A prior suspect classifier may already have attached a
                    # model. Human approval promotes only the exact sample.
                    learning_actor = incident.get("actor_id", actor) if retryable else actor
                    learned_model = self.learn_exact(
                        sample, cid, learning_actor, trusted=bool(learning_actor)
                    ) if learning_actor and (not retryable or not incident.get("model")) else None
                    if not incident.get("model"):
                        incident["model"] = (
                            (verdict.model if verdict else None)
                            or learned_model
                        )
                    if results.get("knowledge") is not True:
                        learned = (
                            self.learn_context(incident, "violation", learning_actor)
                            if learning_actor
                            else bool(incident["model"] or (verdict and verdict.human_entry_id))
                        )
                        results["knowledge"] = bool(learned)
                # Enforcement authority is independent from learning capacity.
                # A confirmed protection verdict or an authorized human decision must
                # still execute even if the learning store is full/unavailable.
                confirmed_authority = bool(actor) or bool(verdict and verdict.level == "confirmed")
                checkpoint_ok = True
                try:
                    checkpoint_ok = await self.persist(bot, wait_remote=False)
                except Exception as exc:
                    checkpoint_ok = False
                    incident["learning_checkpoint_error"] = api_failure(exc)
                if results.get("knowledge") is not True:
                    incident["learning_deferred"] = True
                if not checkpoint_ok:
                    incident["learning_checkpoint_deferred"] = True
                if actor and not await self.authorized(bot, actor, cid, capability="execute"):
                    incident["status"] = "approved_pending_execution"
                elif self.mode(cid) == "MONITOR" and not actor:
                    incident["status"] = "monitor_no_action"
                elif confirmed_authority:
                    await self.execute_verified(
                        bot, incident, verdict or Verdict(
                            "confirmed", "authorized moderator report",
                            incident.get("model") or "human-authorized",
                        ),
                    )
                elif not incident.get("model") and not behavioral:
                    incident["status"] = "model_capacity_no_action"
                else:
                    incident["status"] = "learning_checkpoint_failed_no_action"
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
            if (
                incident.get("behavioral_policy")
                and results.get("delete") is True
                and results.get("restrict") is True
            ):
                # Keep only the proof hash and action results for a successful
                # behavior decision; don't turn flood handling into a transcript archive.
                incident["behavioral_fingerprint"] = incident.get("proof")
                incident.pop("sample", None)
                incident["sample_expired"] = True
            resolved_context = self.resolve_context_reviews(incident) if decision == "violation" else []
            new_auto_key = self.learn_automatic(incident, verdict, sample) if decision == "violation" else None
            self.compact_samples()
            incident["outcome_saved"] = True
            if departed_case_closed(incident):
                incident["review_escalation_required"] = False
            sweep = (decision == "violation" and not incident.get("cross_group_child")
                     and self.cross_group_parent_valid(self.state(), incident, cid, incident.get("user_id"), incident.get("proof"))
                     and (incident.get("manual_authorized") is True or (verdict and verdict.level == "confirmed")))
            if sweep:
                incident["cross_group_phase"] = "pending"
                incident["cross_group_pending_at"] = time.time()
            try:
                committed = await self.persist(bot, wait_remote=False)
            except Exception as exc:
                self.trace("decision_checkpoint", cid, incident["message_id"], result="failed", error=api_failure(exc))
                committed = False
            if not committed:
                if sweep:
                    incident["cross_group_phase"] = "stopped"
                incident["outcome_saved"] = False
                incident["review_escalation_required"] = True
                for previous in resolved_context:
                    previous["context_resolution_saved"] = False
                if new_auto_key:
                    store = self.knowledge()
                    store.get("auto_entries", {}).pop(new_auto_key, None)
                    store["revision"] += 1
                    incident.pop("knowledge_id", None)
                    incident["automatic_learning"] = "local_save_failed"
                results["knowledge"] = False
                incident["status"] = "checkpoint_failed"
                self.pending_remote.pop(iid, None)
                self.remote_confirmed.discard(iid)
                self.event(cid, incident["user_id"], incident["message_id"],
                           Verdict("confirmed" if decision == "violation" else "safe", "authorized decision", incident.get("model") or ""),
                           "checkpoint_failed", notify=not actor, persist=False)
            else:
                self.track_remote(incident)
                for previous in resolved_context:
                    self.queue_review_refresh(bot, previous)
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
            if committed and sweep:
                self.queue_duplicate_sweep(bot, incident)
            self.queue_review_refresh(bot, incident)
            if committed and (incident.get("forward_reporter_id") or incident.get("forward_reporter_ids")):
                await self.notify_forward_reporters(bot, incident)
            return bool(committed)

    @staticmethod
    def moderator_actions_verified(incident):
        required = ("delete", "restrict") + (("command",) if incident.get("command_message_id") or incident.get("command_message_ids") else ())
        return (all(incident.get("results", {}).get(key) is True for key in required)
                and all(value is True for value in incident.get("context_delete_results", {}).values()))

    async def execute_verified(self, bot, incident, verdict):
        await self.enforce_incident(bot, incident, verdict, incident["claim_generation"])
        if self.moderator_retry_allowed(incident):
            incident["moderator_retry_attempts"] = 1
            if await self.persist(bot, wait_remote=False):
                await self.enforce_incident(bot, incident, verdict, incident["claim_generation"])

    def moderator_retry_allowed(self, incident):
        if (not incident.get("review_retryable") or incident.get("moderator_retry_attempts", 0) >= 1
                or self.next_api_at - time.monotonic() > 5
                or not self.execution_enabled(incident, incident.get("claim_generation"))):
            return False
        if incident.get("failure_reason") in ("Forbidden", "BadRequest", "insufficient_bot_rights", "administrator_required"):
            return False
        if incident.get("uncertain_operations", {}).get("restrict") or incident.get("restriction_request_accepted"):
            return False
        failure = incident.get("restriction_failure", "")
        if failure == "target_not_restrictable_status:left":
            return False
        if failure.startswith(("bot_cannot_", "default_chat_permissions_", "restriction_requires_")):
            return False
        results = incident.get("results", {})
        return (results.get("restrict") is not True
                or (results.get("delete") is False and not incident.get("uncertain_operations", {}).get("delete"))
                or any(value is False for value in incident.get("context_delete_results", {}).values()))

    def resolve_context_reviews(self, incident):
        """Close prior observations under one saved contextual decision, not new approvals."""
        if incident.get("decision") != "violation" or incident.get("decision_saved") is not True:
            return []
        state, resolved = self.state() or {}, []
        for piece in incident.get("context_evidence", ()):
            base = self.incident_id(incident["chat_id"], piece["message_id"])
            previous = state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base))
            if (not previous or previous["id"] == incident["id"] or previous.get("decision")
                    or previous.get("corrected_decision") or previous.get("proof") != piece["proof"]):
                continue
            previous.update(context_resolved_by=incident["id"], context_resolved_proof=piece["proof"],
                            context_resolution_saved=True, status="context_resolved")
            for event in state.get("events", ()):
                if event.get("incident_id") == previous["id"]:
                    event["notice_closed"] = True
            resolved.append(previous)
        return resolved

    def outcome(self, incident, fresh=True, *, moderator_view=False):
        if moderator_view:
            return self.moderator_outcome(incident, fresh=fresh)
        if incident.get("context_resolved_by") and incident.get("context_resolved_proof") == incident.get("proof"):
            parent = (self.state() or {}).get("incidents", {}).get(incident["context_resolved_by"])
            if parent and parent["id"] != incident["id"] and not parent.get("context_resolved_by"):
                return self.outcome(parent, fresh=False) + "\nعولجت هذه الرسالة ضمن الإعلان المجمع الموثّق."
        complete = self.review_complete(incident)
        saved = incident.get("decision") and incident.get("decision_saved") is not False
        title = ("تمت المعالجة مسبقاً" if not fresh and saved and complete else "تمت المعالجة" if complete
                 else "تحتاج تدخلاً إدارياً" if saved else "مراجعة المحتوى")
        if incident.get("uncertain_operations"):
            title = "تعذّر التحقق"
        results = incident.get("results", {})
        content_state, account_state = self.verified_action_summary(incident)
        decision = incident.get("corrected_decision") or incident.get("decision")
        if decision == "safe":
            if results.get("delete") is not True:
                content_state = "لم يُطلب حذف بموجب هذا القرار"
            if results.get("restrict") is not True:
                account_state = "لم يُطلب تقييد بموجب هذا القرار"
        label = "اعتماد محتوى سليم" if decision == "safe" else "اعتماد مخالفة" if saved else "لم يُحفظ قرار"
        lines = [OK_IDENTITY, "🛡️ " + title, "━━━━━━━━━━━━━━",
                 label, "المجموعة: " + self.group_title(incident.get("chat_id")),
                 "السبب: " + decision_explanation(incident.get("review_reason") or incident.get("category")),
                 content_state, account_state]
        name = self.actor_name(incident.get("actor_id"), incident.get("actor_name"))
        if incident.get("corrected_decision"):
            lines.append("يوجد تصحيح إداري؛ راجع الحالة الموثّقة والقيود الحالية.")
        elif saved and incident.get("actor_id") and name and name not in ("مشرف مخول", "المشرف المخول"):
            lines.append("👤 صاحب القرار: " + str(name)[:128])
        elif saved and incident.get("actor_id") == 0:
            lines.append("🤖 القرار: حماية تلقائية")
        if saved and not incident.get("corrected_decision") and isinstance(incident.get("decided_at"), (int, float)) and incident["decided_at"] > 0:
            lines.append("🕒 القرار: " + self.saudi_time(incident["decided_at"]))
        action_times = [stamp for stamp in incident.get("confirmed_action_at", {}).values()
                        if isinstance(stamp, (int, float)) and stamp > 0]
        if action_times:
            lines.append("🕒 التنفيذ المؤكد: " + self.saudi_time(max(action_times)))
        if incident.get("outcome_saved") is False:
            lines.append("لم يتأكد حفظ النتيجة النهائية؛ تبقى الحالة قابلة للاستكمال.")
        status_note = {
            "source_capture_required": "محتوى الأصل غير متاح لإثبات القرار.",
            "stale_source_no_action": "دليل المصدر قديم؛ لم يُنفّذ إجراء جديد.",
            "source_changed_no_action": "تغيّر الأصل؛ يلزم التحقق من نسخته الحالية.",
            "missing_bot_rights": "صلاحيات البوت غير كافية للإجراء.",
            "approved_pending_execution": "القرار محفوظ؛ صلاحية التنفيذ غير متاحة حالياً.",
            "monitor_no_action": "وضع المراقبة لا يجيز العقوبة التلقائية.",
            "protected_account_no_action": "الحساب محمي من هذا الإجراء.",
        }.get(incident.get("status"))
        if status_note:
            lines.append(status_note)
        if incident.get("uncertain_operations", {}).get("delete"):
            lines.append("نتيجة الحذف مجهولة؛ يلزم التحقق من الأصل قبل إعادة المحاولة.")
        if incident.get("failure_reason"):
            lines.append("سبب تعذر الإجراء: " + str(incident["failure_reason"])[:160])
        context_results = incident.get("context_delete_results", {})
        if context_results:
            lines.append(f"رسائل السياق: أُزيل {sum(value is True for value in context_results.values())} من {len(context_results)}.")
        lines += ["━━━━━━━━━━━━━━", "لا يلزم إجراء إضافي." if complete else "راجع الحالة واستكمل الجزء المسموح فقط."]
        return "\n".join(lines)

    def review_result_ready(self, incident):
        closure = incident.get("administrative_closure") or {}
        if closure.get("phase") == "committed" and closure.get("remote_confirmed") is True:
            return True
        if incident.get("corrected_decision"):
            return self.review_complete(incident)
        if incident.get("context_resolved_by"):
            parent = (self.state() or {}).get("incidents", {}).get(incident["context_resolved_by"])
            return bool(parent and not parent.get("context_resolved_by") and self.review_result_ready(parent))
        return bool(incident.get("decision") and incident.get("decision_saved") is not False
                    and incident.get("outcome_saved") is not False and incident.get("status") != "processing")

    @staticmethod
    def verified_action_summary(incident):
        """Friendly factual outcome, not a claim of unobserved Telegram activity."""
        results = incident.get("results") or {}
        member = incident.get("target_member_status")
        if incident.get("delete_confirmed_absent"):
            content = "✅ المحتوى غير موجود بالمجموعة؛ جهة الحذف غير موثقة"
        elif results.get("delete") is True:
            content = "✅ تم حذف المحتوى المخالف"
        elif (incident.get("uncertain_operations") or {}).get("delete"):
            content = "🟠 نتيجة حذف المحتوى تحتاج تحققاً من Telegram بعد انقطاع الاتصال"
        elif incident.get("failure_reason") in ("Forbidden", "insufficient_bot_rights", "administrator_required"):
            content = "⚠️ المحتوى باقٍ: البوت لا يملك صلاحية حذفه"
        else:
            content = "⚠️ لم تُسجّل نتيجة حذف مؤكدة؛ راجع حالة الرسالة"
        if results.get("restrict") is True:
            account = "🔒 الحساب مقيّد مسبقاً" if incident.get("existing_restriction") else "🔒 تم تقييد الحساب"
        elif member == "left":
            account = "👤 الحساب غادر المجموعة قبل تنفيذ التقييد"
        elif member == "kicked":
            account = "⛔ الحساب محظور مسبقاً من المجموعة"
        else:
            failure = str(incident.get("restriction_failure") or "")
            if failure.startswith("bot_cannot_") or failure in ("Forbidden", "insufficient_bot_rights", "administrator_required"):
                account = "⚠️ لم يُقيّد الحساب: صلاحيات البوت لا تسمح بذلك"
            elif incident.get("restriction_request_accepted"):
                account = "🟠 استلم Telegram طلب التقييد لكن لم يؤكد نتيجته؛ لم يُكرر الطلب"
            elif "lookup" in failure or "permissions" in failure or "status_unavailable" in failure:
                account = "⚠️ لم يُنفذ التقييد: تعذر التحقق من عضوية الحساب أو صلاحياته"
            elif "timeout" in failure.lower() or (incident.get("uncertain_operations") or {}).get("restrict"):
                account = "🟠 نتيجة التقييد تحتاج تحققاً من Telegram بعد انقطاع الاتصال"
            else:
                account = "⚠️ لا توجد نتيجة تقييد مثبتة؛ السبب التفصيلي في سجل التنفيذ"
        return content, account

    def moderator_outcome(self, incident, fresh=True):
        if incident.get("context_resolved_by"):
            parent = (self.state() or {}).get("incidents", {}).get(incident["context_resolved_by"])
            if parent and not parent.get("context_resolved_by"):
                return self.moderator_outcome(parent, fresh=False)
        saved = bool(incident.get("decision") and incident.get("decision_saved") is not False)
        complete = self.review_complete(incident)
        title = ("تمت المعالجة مسبقاً" if saved and not fresh and complete else "تمت المعالجة" if complete else
                 "جاري تنفيذ القرار" if saved and incident.get("status") == "processing" else
                 "تحتاج تدخلاً إدارياً" if saved else "مراجعة المحتوى")
        results = incident.get("results", {})
        decision = incident.get("corrected_decision") or incident.get("decision")
        lines = [OK_IDENTITY, "🛡️ " + title, "━━━━━━━━━━━━━━"]
        closure = incident.get("administrative_closure") or {}
        if closure.get("phase") == "committed" and closure.get("remote_confirmed") is True:
            lines.append("📁 قرار إداري محفوظ: " + ("محتوى سليم" if closure.get("verdict") == "safe" else "محتوى مخالف") + "؛ لا يعني حذف الرسالة أو تقييد الحساب.")
        elif closure:
            lines.append("⏳ قرار إداري محلي غير مؤكد النسخ؛ الحالة لم تُغلق وتحتاج استكمال الحفظ.")
        if saved:
            lines.append("محتوى سليم." if decision == "safe" else "محتوى مخالف.")
        else:
            lines.append("اختر: محتوى مخالف أو محتوى سليم.")
        if decision == "safe":
            lines.append("لم يُطلب حذف أو تقييد بموجب هذا القرار.")
        else:
            lines.extend(self.verified_action_summary(incident))
            if saved:
                learned = results.get("knowledge")
                lines.append("🧠 تم حفظ المخالفة للمعرفة" if learned is True else
                             "🧠 لم يثبت حفظ التعلم؛ راجع سجل الحفظ" if learned is False else
                             "🧠 لم يُثبت تسجيل التعلم بعد")
        if incident.get("corrected_decision"):
            lines.append("يوجد تصحيح إداري مسجل؛ راجع حالة القيود مع الإدارة.")
        elif saved and incident.get("actor_id"):
            lines.append("👤 صاحب القرار: " + self.actor_name(incident.get("actor_id"), incident.get("actor_name")))
        elif saved and incident.get("actor_id") == 0:
            lines.append("القرار: حماية تلقائية")
        if saved and not incident.get("corrected_decision") and isinstance(incident.get("decided_at"), (int, float)) and incident["decided_at"] > 0:
            lines.append("🕒 القرار: " + self.saudi_time(incident["decided_at"]))
        times = [stamp for stamp in incident.get("confirmed_action_at", {}).values() if isinstance(stamp, (int, float)) and stamp > 0]
        if complete and times:
            lines.append("🕒 التنفيذ: " + self.saudi_time(max(times)))
        if saved and not complete and incident.get("status") != "processing":
            failure = str(incident.get("restriction_failure") or incident.get("failure_reason") or "")
            if incident.get("outcome_saved") is False:
                reason = "لم يتأكد حفظ النتيجة النهائية؛ يلزم تحقق الإدارة من الحالة."
            elif "bot_cannot_" in failure or failure in ("Forbidden", "insufficient_bot_rights", "administrator_required"):
                reason = "صلاحيات البوت لا تسمح بإتمام الإجراء؛ يراجعها مسؤول المجموعة."
            elif "permissions" in failure or "lookup" in failure:
                reason = "تعذر التحقق من صلاحيات الحساب اللازمة لتقييده بأمان."
            elif failure == "telegram_rate_limited":
                reason = "طلب Telegram الانتظار؛ توقفت المحاولات التلقائية عند الحد المسموح."
            elif incident.get("uncertain_operations") or "timeout" in failure.lower() or "TimedOut" in failure:
                reason = "تعذر تأكيد استجابة Telegram؛ لن تتكرر عملية مجهولة النتيجة."
            elif incident.get("status") in ("source_changed_no_action", "context_evidence_changed", "stale_source_no_action"):
                reason = "دليل الرسالة تغير أو لم يعد متاحاً؛ توقف الإجراء بأمان."
            else:
                reason = "لم يؤكد Telegram اكتمال الإجراء؛ يلزم فحص الحالة من الإدارة."
            lines += [reason, "الحالة محفوظة للمراجعة الإدارية. المرجع: " + incident["id"]]
        elif complete:
            lines.append("لا يلزم إجراء إضافي.")
        return "\n".join(lines)

    def review_complete(self, item):
        if item.get("context_resolution_saved") and item.get("context_resolved_proof") == item.get("proof"):
            parent = (self.state() or {}).get("incidents", {}).get(item.get("context_resolved_by"))
            return bool(parent and not parent.get("context_resolved_by") and self.review_complete(parent))
        if (not item.get("decision") or item.get("decision_saved") is False
                or item.get("outcome_saved") is False):
            return False
        if departed_case_closed(item):
            return True
        if item.get("corrected_decision"):
            return False  # Corrections retain their existing reconciliation path.
        if item.get("decision") == "safe":
            return item.get("status") == "safe_no_action"
        if item.get("status") in ("processing", "checkpoint_failed", "decision_checkpoint_failed_no_action",
                                  "learning_checkpoint_failed_no_action", "action_uncertain"):
            return False
        required = ("delete", "restrict") + (("command",) if item.get("command_message_id") or item.get("command_message_ids") else ())
        return (all(item.get("results", {}).get(key) is True for key in required)
                and all(value is True for value in item.get("context_delete_results", {}).values()))

    def original_message_link(self, item):
        source = item.get("source") or {}
        mid, cid = item.get("message_id"), item.get("chat_id")
        if type(mid) is not int or mid <= 0 or type(cid) is not int:
            return None, "رابط الأصل غير متاح: معرّفات الرسالة غير مؤكدة."
        kind = source.get("chat_type")
        if kind not in ("group", "supergroup", "channel"):
            return None, "رابط الأصل غير متاح: نوع المجموعة غير موثّق."
        username = source.get("chat_username")
        if isinstance(username, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{4,31}", username):
            return f"https://t.me/{username}/{mid}", "قد لا تكون الرسالة متاحة بعد حذفها."
        if kind in ("supergroup", "channel") and str(cid).startswith("-100") and str(cid)[4:].isdigit() and int(str(cid)[4:]) > 0:
            return f"https://t.me/c/{str(cid)[4:]}/{mid}", "يتطلب الرابط عضوية المجموعة؛ قد تكون الرسالة محذوفة."
        return None, "رابط الأصل غير متاح: لا يوجد رابط Telegram صالح لهذا النوع."

    def review_controls(self, item, *, can_action=True, can_export=True):
        iid, token = item["id"], item["proof"][:10]
        Button = self.h["InlineKeyboardButton"]
        rows = []
        link, _ = self.original_message_link(item)
        if link and not self.review_result_ready(item) and not item.get("decision") and not item.get("context_resolved_by"):
            rows.append([Button("مشاهدة الرسالة الأصلية ↗", url=link)])
        if can_action:
            for label, callback in self.review_action_buttons(item):
                rows.append([Button(label, callback_data=callback)])
        if self.review_result_ready(item):
            rows.append([Button("حسناً", callback_data=f"protect:ack:{iid}:{token}")])
        files = self.case_file_buttons(item) if can_export else []
        if files:
            rows.append([Button(label,callback_data=callback) for label,callback in files])
        reporter_id = item.get("forward_reporter_id")
        if reporter_id:
            rows.append([Button("💬 التواصل مع المشرف", url=f"tg://user?id={int(reporter_id)}")])
        return self.h["InlineKeyboardMarkup"](rows)

    async def review_controls_for(self, bot, uid, item):
        plan = self.review_action_plan(item,uid)
        scope = await self.console.allowed(bot,uid,plan["capability"]) if plan["actions"] else set()
        details = await self.console.allowed(bot,uid,"details")
        return self.review_controls(item,can_action=item["chat_id"] in scope,can_export=item["chat_id"] in details)

    async def send_review_photo(self, bot, uid, item):
        # Evidence is private, scoped and never forwarded to ordinary members.
        source = item.get("source") or {}
        evidence = getattr(self, "review_photos", {}).get(f"{item['chat_id']}:{item['message_id']}")
        photo = evidence[1] if evidence and evidence[0] == item.get("proof") else item.get("review_photo_id")
        sample = self.incident_sample(item) or {}
        if (not photo or (not item.get("review_photo_id") and source.get("proof") != item.get("proof"))
                or semantic_analysis.free_visual_child_hold(sample.get("text", ""))
                or "sexual/minors" in (sample.get("free_ai_scores") or {})
                or item["chat_id"] not in await self.console.allowed(bot, uid, "details")
                or not await self.authorized(bot, uid, item["chat_id"], group_only=True, capability="execute" if item.get("decision") and not self.historical_source_missing(item) and not item.get("target_is_admin") else "decide")):
            return False
        try:
            await bot.send_photo(chat_id=uid, photo=photo, caption="🛡️ OK | القرينة الأصلية للمراجعة", has_spoiler=True, protect_content=True)
            seen = self.__dict__.setdefault("_case_photo_seen", OrderedDict())
            key = (uid,item["id"],item.get("proof"))
            seen[key] = time.monotonic()
            seen.move_to_end(key)
            while len(seen)>512: seen.popitem(last=False)
            return True
        except Exception as exc:
            self.trace("review_photo", item["chat_id"], result="failed", error=api_failure(exc))
            return False

    def review_message(self, ids):
        state = self.state() or {}
        item = state.get("incidents", {}).get(ids[0]) if len(ids)==1 else None
        if not item:
            return "الحالة غير متاحة؛ ارجع إلى قائمة المخالفات.", None
        closure = item.get("administrative_closure") or {}
        if closure.get("phase") == "committed" and closure.get("remote_confirmed") is True:
            return self.execution_notice_html(item, fresh=False), self.review_controls(item)
        sample = self.incident_sample(item) or item.get("review_evidence") or {}
        body = sample.get("text") or ("صورة أو وسائط — الأصل غير متاح في هذه البطاقة." if sample.get("attachments") else sample.get("analysis_text") or "لا يوجد نص محفوظ.")
        body = re.sub(r"https?://[^\s<>]+", "[رابط في الأصل]", body).replace("@", "＠")
        results = item.get("results", {})
        if self.pending_historical_decision(item):
            action_lines = ["⏳ سجل طلب الاعتماد؛ الحفظ الخارجي قيد الاستكمال تلقائيا"]
        elif item.get("decision") == "safe" or item.get("corrected_decision") == "safe":
            action_lines = ["✅ محتوى سليم؛ لا تُنفذ عقوبة بسبب هذا القرار"]
        elif item.get("decision") == "violation":
            action_lines = list(self.verified_action_summary(item))
        else:
            action_lines = ["🔎 رصد مؤكد؛ لم ينفذ القرار بعد" if item.get("review_level") == "confirmed" else "🔎 بانتظار قرار المشرف؛ لم تُفرض عقوبة لهذا الاشتباه"]
        lines = ["<b>🛡️ OK | مركز الرصد والحماية</b>",
                 "<b>المجموعة:</b> " + html.escape(self.group_title(item["chat_id"])),
                 "<b>الحساب:</b> " + self.account_link(item.get("user_id"), item.get("sender_name") or "غير متاح"),
                 "<b>السبب:</b> " + html.escape(decision_explanation(item.get("review_reason") or item.get("category"))),
                 *[html.escape(line) for line in action_lines]]
        if item.get("forward_reporter_id"):
            lines.append("👤 المبلّغ: " + self.account_link(item.get("forward_reporter_id"), item.get("forward_reporter_name")))
            stamp = (item.get("source") or {}).get("date") or item.get("at")
            if isinstance(stamp, (int, float)) and stamp > 0:
                lines.append("📅 تاريخ القرينة: " + time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(stamp + 10800)))
        if item.get("target_is_admin"):
            lines.append("⚠️ المخالفة صادرة من حساب مشرف؛ إزالة الإشراف مسؤولية الإدارة.")
        if item.get("corrected_decision") or item.get("decision"):
            if item.get("status") == "protected_account_no_action":
                lines.append("لم تنفذ عقوبة: الحساب مستثنى من الحماية.")
            lines.append("القرار: " + ("محتوى سليم" if (item.get("corrected_decision") or item.get("decision")) == "safe" else "محتوى مخالف"))
        if departed_case_closed(item):
            lines.append("المراجعة مغلقة؛ لم ينفذ تقييد بسبب مغادرة الحساب.")
        elif item.get("outcome_saved") is False:
            lines.append("لم يتأكد حفظ نتيجة التنفيذ النهائية؛ الحالة ما زالت للمراجعة.")
        if not self.review_complete(item):
            lines[0] = "<b>🚨 OK | مخالفات تتطلب تدخلك</b>" if not item.get("decision") else lines[0]
        if item.get("actor_id"):
            lines.append("صاحب القرار: " + self.account_link(item["actor_id"], item.get("actor_name"), role=True))
        if not item.get("context_resolved_by"):
            lines += ["<b>دليل المخالفة</b>",
                      "<blockquote expandable>" + html.escape(body[:1800]) + ("…" if len(body) > 1800 else "") + "</blockquote>"]
        _, link_note = self.original_message_link(item)
        if not item.get("decision") and not item.get("context_resolved_by"):
            lines.append(html.escape(link_note))
        return "\n\n".join(lines), self.review_controls(item)

    async def refresh_reviews(self, bot, incident):
        """Keep the result for the deciding moderator and retire peers' cards."""
        incident = (self.state() or {}).get("incidents", {}).get(incident["id"])
        if not incident:
            return
        notices = list(incident.get("notices", {}).items())
        executor = str(incident.get("execution_actor_id") or incident.get("actor_id") or "")
        changed = False

        async def update(uid, record):
            nonlocal changed
            try:
                recipient = int(uid)
                if not await self.authorized(bot, recipient, incident["chat_id"], group_only=True):
                    await bot.edit_message_reply_markup(chat_id=recipient, message_id=record["message_id"], reply_markup=None)
                    return
                if (self.review_complete(incident) or (incident.get("actor_id") and self.review_result_ready(incident))) and uid != executor and not record.get("result"):
                    try:
                        await bot.delete_message(chat_id=recipient, message_id=record["message_id"])
                    except Exception as exc:
                        if exc.__class__.__name__ == "BadRequest" and "message to delete not found" in str(exc).lower():
                            if incident.get("notices", {}).get(uid) == record:
                                incident.get("notices", {}).pop(uid, None)
                                changed = True
                            return
                        # Telegram may reject deletion of an old card; remove controls
                        # and replace its content with a short closed-state notice.
                        try:
                            await bot.edit_message_text(
                                chat_id=recipient,
                                message_id=record["message_id"],
                                text=self.execution_notice_html(incident, fresh=False),
                                reply_markup=await self.review_controls_for(bot,recipient,incident),
                                parse_mode="HTML",
                            )
                            record["result"] = True
                            changed = True
                        except Exception as exc:
                            self.trace("review_retire", incident["chat_id"], result="failed", error=api_failure(exc))
                            return
                        return  # Edited confirmation remains tracked for acknowledgement.
                    if incident.get("notices", {}).get(uid) == record:
                        incident.get("notices", {}).pop(uid, None)
                        changed = True
                    return
                text, _ = self.review_message([incident["id"]])
                keyboard = await self.review_controls_for(bot,recipient,incident)
                await bot.edit_message_text(
                    chat_id=recipient,
                    message_id=record["message_id"],
                    text=text,
                    reply_markup=keyboard,
                    disable_web_page_preview=True,
                    parse_mode="HTML",
                )
            except Exception as exc:
                if exc.__class__.__name__ == "BadRequest" and "message is not modified" in str(exc).lower():
                    return
                self.trace("review_refresh", incident["chat_id"], result="failed", error=api_failure(exc))

        await asyncio.gather(*(update(uid, record) for uid, record in notices))
        if changed:
            # Private-card cleanup is UI housekeeping; do not upload a checkpoint.
            self.h["save_state"](sync=True)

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
        if not actor or not chat or chat.type not in ("group", "supergroup"):
            return
        # A command is never a public moderation notice. Remove it BEFORE
        # access checks, checkpointing or member lookups can block on Telegram.
        command_deleted = False
        try:
            await asyncio.wait_for(
                context.bot.delete_message(chat_id=chat.id, message_id=message.message_id),
                timeout=3.0,
            )
            command_deleted = True
        except Exception as exc:
            self.trace("x_command_cleanup", chat.id, message.message_id,
                       result="failed", error=api_failure(exc))
        is_owner = bool(self.h["_is_bot_owner"](actor.id))
        allowed = is_owner or (
            await self.console.may(context.bot, actor.id, chat.id, "execute")
            and await self.console.may(context.bot, actor.id, chat.id, "decide")
        )
        if not allowed:
            self.trace("security_denied", chat.id, actor=actor.id, action="x")
            # Never repost a hidden /x or create a warning visible to members.
            return

        async def private_result(text):
            try:
                await context.bot.send_message(chat_id=actor.id, text=text, parse_mode="HTML", disable_web_page_preview=True)
            except Exception as exc:
                self.trace("x_receipt", chat.id, result="failed", reason=api_diagnostic(exc))

        async def send_receipt(incident, *, fresh=True):
            try:
                await self.execution_receipt(context.bot, actor.id, incident, fresh=fresh)
            except Exception as exc:
                self.trace("x_receipt", chat.id, result="failed", reason=api_diagnostic(exc))

        async def report_failure(reason):
            self.trace("x_execution", chat.id, result="not_completed", reason=str(reason)[:240])
            await private_result("<b>🛡️ " + html.escape(OK_IDENTITY) + "</b>\n\n<b>🟠 لم يكتمل التنفيذ</b>\n" + html.escape(str(reason)))

        if self.mode(chat.id) == "OFF" or self.h["_release_locked"]():
            await report_failure(
                "الحماية متوقفة؛ لم ينفذ إجراء أو تعلم جديد."
                if self.mode(chat.id) == "OFF"
                else "الإيقاف الطارئ مفعل."
            )
            return
        target = getattr(message, "reply_to_message", None)
        if (
            not target
            or getattr(getattr(target, "chat", None), "id", chat.id) != chat.id
        ):
            await report_failure("استخدم /x رداً على رسالة داخل المجموعة نفسها.")
            return
        user, sender = (
            getattr(target, "from_user", None),
            getattr(target, "sender_chat", None),
        )
        if not user and not sender:
            await report_failure("تعذر تحديد مرسل الرسالة؛ لم يقيّد البوت أي حساب.")
            return
        self.remember_actor(actor, chat.id)
        sample = content(target)
        indexed = self.security_index.get(f"{chat.id}:{target.message_id}")
        if (indexed and indexed.get("sample", {}).get("visual_hashes")
                and indexed["sample"].get("source_fingerprint") == sample.get("source_fingerprint")):
            # Reuse the already inspected, bounded sample for explicit /x reports.
            # The temporary media bytes and Telegram file identifier are absent.
            sample = copy.deepcopy(indexed["sample"])
        self.remember_source(target, chat.id, user, sender, sample)
        source = self.sources.get(f"{chat.id}:{target.message_id}")
        if not source:
            await report_failure("تعذر إثبات مصدر الرسالة الأصلية؛ لم ينفذ حذف أو تقييد.")
            return
        incident = self.incident(
            chat.id,
            source["user_id"],
            target.message_id,
            sample,
            kind="manual",
            source=source,
        )
        # A direct reply supplies fresh Telegram evidence even for an incident
        # restored from backup. Rebind only the identical source and identity.
        if (incident.get("proof") != source.get("proof")
                or incident.get("user_id") != source.get("user_id")):
            await report_failure("تعذر مطابقة مصدر المخالفة.")
            return
        active_lock = self.decision_locks.get(incident["id"])
        if active_lock and active_lock.locked():
            await report_failure("المعالجة جارية لهذا المحتوى؛ لم يبدأ إجراء مكرر.")
            return
        incident["source"] = copy.deepcopy(source)
        incident["sample"] = copy.deepcopy(sample)
        # A direct reply authorizes this exact message, not stale contextual siblings.
        if not incident.get("decision") and not incident.get("context_resolved_by"):
            incident.pop("context_evidence", None)
            incident.pop("context_delete_results", None)
        if command_deleted:
            incident.setdefault("command_deleted_ids", [])
            if message.message_id not in incident["command_deleted_ids"]:
                incident["command_deleted_ids"].append(message.message_id)
            incident.setdefault("results", {})["command"] = True
        # Explicit authorized moderation must enforce before learning, not
        # depend on classifier/model capacity or historical archival.
        incident["moderator_review"] = True
        incident["explicit_x"] = True
        # A completed incident is never punished twice. Failed/uncertain
        # operations remain retryable for this exact source and retain their
        # per-operation completion markers.
        if incident.get("decision"):
            done = incident.get("results", {})
            required = ("delete", "restrict", "knowledge")
            if incident.get("command_message_id") or incident.get("command_message_ids"):
                required += ("command",)
            if done.get("restrict") is True and incident.get("user_id"):
                try:
                    current_member = await context.bot.get_chat_member(
                        chat.id, incident["user_id"]
                    )
                    until = getattr(current_member, "until_date", 0)
                    until = until.timestamp() if hasattr(until, "timestamp") else until
                    fully_restricted = bool(
                        current_member.status == "restricted"
                        and not until
                        and all(
                            getattr(current_member, name, None) is False
                            for name in PERMISSIONS
                        )
                    )
                except Exception as exc:
                    incident["restriction_reconcile_error"] = api_diagnostic(exc)
                    await report_failure(
                        "تعذر التحقق من حالة التقييد: " + api_failure(exc)
                        + ". لم يكرر البوت الإجراء دون تحقق."
                    )
                    return
                if not fully_restricted:
                    done["restrict"] = None
                    incident["status"] = "action_incomplete"
            if all(done.get(key) is True for key in required):
                if message.message_id not in set(
                    incident.get("command_deleted_ids", [])
                ):
                    try:
                        await context.bot.delete_message(
                            chat_id=chat.id, message_id=message.message_id
                        )
                    except Exception:
                        pass
                if self.cross_group_parent_valid(self.state(), incident, chat.id, incident.get("user_id"), incident.get("proof")):
                    incident["cross_group_phase"] = "pending"
                    incident["cross_group_pending_at"] = time.time()
                    if await self.persist(context.bot, wait_remote=False):
                        self.queue_duplicate_sweep(context.bot, incident)
                await send_receipt(incident, fresh=False)
                return
            if incident.get("decision") != "violation":
                await report_failure("سبق إغلاق البلاغ دون اعتماد مخالفة؛ لم يكرر البوت الإجراء.")
                return
            ids = incident.setdefault(
                "command_message_ids",
                [incident["command_message_id"]]
                if incident.get("command_message_id")
                else [],
            )
            if message.message_id not in ids:
                ids.append(message.message_id)
            incident["command_message_id"] = ids[0]
        else:
            incident["command_message_id"] = message.message_id
            incident["command_message_ids"] = [message.message_id]
        # A duplicate /x arriving while the same incident is being committed is
        # neither a failed moderation nor a new request.  Keep it silent and do
        # not send a misleading private partial-result message.
        active_lock = self.decision_locks.get(incident["id"])
        if active_lock and active_lock.locked():
            await report_failure("المعالجة جارية لهذا البلاغ؛ لم يبدأ إجراء مكرر.")
            return
        try:
            fresh = await self.decide(
                context.bot,
                incident,
                "violation",
                actor.id,
                retry_partial=bool(incident.get("decision")),
            )
        except Exception as exc:
            self.trace(
                "x_execution", chat.id, target.message_id,
                result="failed", reason=api_diagnostic(exc),
            )
            await report_failure("تعذر التنفيذ بسبب: " + api_failure(exc))
            return
        self.measurements.add("x_command", (time.perf_counter() - started) * 1000)
        if fresh and all(
            incident.get("results", {}).get(key) is True
            for key in ("delete", "restrict", "command", "knowledge")
        ):
            pass  # Report the actual result privately below.
        # This is a partial outcome, not a reason string. Keep the actual
        # operation status and diagnostic instead of nesting/truncating headers.
        self.trace("x_execution", chat.id, target.message_id,
                   result="completed" if self.review_complete(incident) else "partial_or_unconfirmed", status=incident.get("status"),
                   delete=incident.get("results", {}).get("delete"),
                   restrict=incident.get("results", {}).get("restrict"),
                   command=incident.get("results", {}).get("command"),
                   knowledge=incident.get("results", {}).get("knowledge"),
                   reason=incident.get("restriction_failure") or incident.get("failure_reason"))
        if not fresh and not incident.get("decision"):
            await report_failure("لم يثبت اعتماد القرار؛ راجع سجل decision_blocked أو حالة الحفظ.")
            return
        await send_receipt(incident, fresh=bool(fresh))

    def appeal_authorized(self, actor, parent, ticket):
        return bool(ticket and ticket.get("status") == "processing"
                    and ticket.get("incident_id") == parent.get("id")
                    and ticket.get("chat_id") == parent.get("chat_id")
                    and ticket.get("uid") == parent.get("user_id") != actor
                    and not self.h["_release_locked"]()
                    and self.h.get("_support_allowed", lambda _: False)(actor))

    async def correct(self, query, bot, actor, iid, decision, *, appeal_ticket=None):
        if decision not in ("safe", "violation"):
            return
        parent = self.state().get("incidents", {}).get(iid) if self.state() else None
        if parent and not (self.appeal_authorized(actor, parent, appeal_ticket) if appeal_ticket is not None else (await self.central(bot, actor) or await self.authorized(bot, actor, parent["chat_id"], group_only=True, capability="decide"))):
            return
        if not parent or self.records.is_excluded(iid) or parent.get("corrected_decision") == decision:
            return
        lock = self.decision_locks.setdefault(iid, asyncio.Lock())
        if lock.locked():
            await query.message.reply_text("الطلب قيد التنفيذ؛ لا تصحيح متزامن.")
            return
        async with lock:
            if self.records.is_excluded(iid) or parent.get("corrected_decision") == decision:
                return
            parent["cancelled"] = True
            parent.setdefault("corrections", []).append(
                {"decision": decision, "actor_id": actor, "at": time.time()}
            )
            parent["corrected_decision"] = decision
            if decision == "safe":
                store = self.knowledge()
                key = parent.get("knowledge_id")
                self.archive_auto_override(key, "safe", self.incident_sample(parent))
                auto_entry = store.get("auto_entries", {}).get(key)
                entry = auto_entry or store.get("entries", {}).get(key)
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
                    if auto_entry is not None:
                        entry["corrected_safe"] = True
                    self.knowledge()["revision"] += 1
                self.generation += 1
                self.learn_context(parent, "safe", actor)
                model = self.state()["models"].get(parent.get("model")) or self.records.cached("models", parent.get("model"))
                if model:
                    model.update(
                        enabled=False, blocked_learning=True, status="disabled"
                    )
                    self.records.override("models", parent.get("model"), enabled=False, blocked_learning=True, status="disabled")
                if key:
                    self.records.override("entries", key, enabled=False, level="disabled")
                if not await self.persist(bot):
                    parent["correction_status"] = "checkpoint_failed"
                    return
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
                        bot, actor, parent["chat_id"], parent["user_id"], appeal_ticket=appeal_ticket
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
                f"سُجل التصحيح بواسطة {self.actor_name(actor)}: {human(parent['correction_status'])}. لا يمكن استعادة الرسالة المحذوفة بهوية مرسلها."
            )

    async def member_update(self, update, context):
        change = getattr(update, "chat_member", None)
        if not change or not self.state():
            return
        new_member = getattr(change, "new_chat_member", None)
        user = getattr(new_member, "user", None)
        if not user:
            return
        cid, target = change.chat.id, user.id
        record = self.state()["restrictions"].get(f"{cid}:{target}")
        if not record or record.get("status") == "restored":
            return
        actor = getattr(change, "from_user", None)
        try:
            own_id = (await context.bot.get_me()).id
            if actor and actor.id == own_id:
                return
        except Exception:
            own_id = None

        # Telegram's chat-member update is authoritative only after comparing
        # with a fresh member lookup. On lookup failure, fail closed against any
        # queued bot action, but do not claim that the member was unrestricted.
        try:
            actual = await context.bot.get_chat_member(cid, target)
        except Exception as exc:
            if not record.get("external_change"):
                record["external_change"] = True
                record["reconciliation"] = "lookup_unavailable"
                incident = self.state().get("incidents", {}).get(
                    record.get("incident_id")
                )
                if incident:
                    incident["cancelled"] = True
                    incident["cancelled_reason"] = "restriction_state_unavailable"
                self.h["logger"].warning(
                    "restriction_reconcile group=%s result=lookup_failed reason=%s",
                    cid,
                    api_failure(exc),
                )
                self.h["save_state"](sync=True)
            return

        actual_status = getattr(actual, "status", "unknown")
        resulting_status = "restored" if actual_status == "member" else "externally_changed"
        if (
            record.get("external_change") is True
            and record.get("actual_status") == actual_status
            and record.get("status") == resulting_status
        ):
            return

        actor_id = getattr(actor, "id", None)
        actor_authorized = False
        if actor_id is not None and actor_id != own_id:
            try:
                actor_member = await context.bot.get_chat_member(cid, actor_id)
                actor_authorized = actor_member.status in ("creator", "administrator")
            except Exception:
                pass

        record["external_change"] = True
        record["restriction_confirmed"] = False
        record["status"] = resulting_status
        record["actual_status"] = actual_status
        record["reconciliation"] = (
            "administrator_lifted"
            if record["status"] == "restored" and actor_authorized
            else "external_state_change"
        )
        if actor_authorized:
            record["manual_change_by"] = actor_id
        record["manual_change_at"] = time.time()
        incident = self.state().get("incidents", {}).get(record.get("incident_id"))
        if incident:
            incident["cancelled"] = True
            incident["cancelled_reason"] = "restriction_changed_in_telegram"
            incident.pop("pending_operation", None)
        self.h["logger"].info(
            "restriction_reconcile group=%s result=%s actor_verified=%s",
            cid,
            record["reconciliation"],
            actor_authorized,
        )
        self.h["save_state"](sync=True)

    async def reconcile_restrictions(self, bot, *, concurrency=4):
        """Reconcile bot-owned restriction records with Telegram's current state."""
        state = self.state()
        if not state:
            return {"checked": 0, "changed": 0, "unavailable": 0}
        pending = [
            record
            for record in state.get("restrictions", {}).values()
            if record.get("restriction_confirmed") is True
            and record.get("status") not in ("restored", "externally_changed")
        ]
        semaphore = asyncio.Semaphore(max(1, min(int(concurrency), 8)))
        counts = {"checked": 0, "changed": 0, "unavailable": 0}
        changed = False

        async def check(record):
            nonlocal changed
            async with semaphore:
                cid, uid = record.get("chat_id"), record.get("user_id")
                try:
                    member = await bot.get_chat_member(cid, uid)
                except Exception as exc:
                    counts["unavailable"] += 1
                    self.h["logger"].warning(
                        "restriction_reconcile group=%s result=lookup_failed reason=%s",
                        cid,
                        api_failure(exc),
                    )
                    return
                counts["checked"] += 1
                until = getattr(member, "until_date", 0)
                until = until.timestamp() if hasattr(until, "timestamp") else until
                still_owned = (
                    member.status == "restricted"
                    and not until
                    and all(getattr(member, name, None) is False for name in PERMISSIONS)
                )
                if still_owned:
                    return
                async with self.lock:
                    actual_status = getattr(member, "status", "unknown")
                    record["external_change"] = True
                    record["restriction_confirmed"] = False
                    record["actual_status"] = actual_status
                    record["status"] = (
                        "restored" if actual_status == "member" else "externally_changed"
                    )
                    record["reconciliation"] = "restart_reconciled"
                    incident = state.get("incidents", {}).get(record.get("incident_id"))
                    if incident:
                        incident["cancelled"] = True
                        incident["cancelled_reason"] = "restriction_reconciled_at_startup"
                        incident.pop("pending_operation", None)
                    counts["changed"] += 1
                    changed = True

        await asyncio.gather(*(check(record) for record in pending))
        if changed:
            self.h["save_state"](sync=True)
        return counts

    @staticmethod
    def critical_notice(status, reason):
        if status == "review_only":
            return True  # Unresolved review cases must reach authorized reviewers.
        return status in {"checkpoint_failed", "action_uncertain", "learning_checkpoint_failed_no_action", "decision_checkpoint_failed_no_action", "missing_bot_rights", "deleted_restriction_unavailable", "restricted_delete_unconfirmed", "action_incomplete"}

    def event(self, cid, uid, mid, verdict, status, *, notify=True, persist=True):
        state = self.state()
        if state is None:
            return

        def save_protection_checkpoint():
            reason = self.h.get("_REMOTE_CHECKPOINT_REASON")
            token = reason.set("protection") if reason is not None else None
            try:
                self.h["save_state"]()
            finally:
                if reason is not None:
                    reason.reset(token)

        if self.mode(cid) == "OFF" or not self.critical_notice(status, verdict.reason):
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
            changed = any(
                existing.get(key) != value
                for key, value in (
                    ("level", verdict.level),
                    ("reason", verdict.reason),
                    ("model", verdict.model),
                    ("status", status),
                    ("notice_closed", not notify),
                )
            )
            existing.update(
                level=verdict.level,
                reason=verdict.reason,
                model=verdict.model,
                status=status,
                notice_closed=not notify,
            )
            if changed and persist:
                save_protection_checkpoint()
            if notify and not existing.get("notice_closed"):
                self.arm_notice(cid)
            return changed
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
        # Keep unfinished notices deliverable; only completed operational events
        # use the rolling window. The incident remains the durable audit record.
        closed = [event for event in state["events"] if event.get("notice_closed")]
        expired = {id(event) for event in closed[:-300]}
        if expired:
            state["events"][:] = [event for event in state["events"] if id(event) not in expired]
        if persist:
            save_protection_checkpoint()
        if notify:
            self.arm_notice(cid)
        return True

    def arm_notice(self, cid):
        if self.mode(cid) == "OFF":
            return
        running = self.notice_tasks.get(cid)
        if running is not None and not running.done():
            return
        self.trace("notification_queue", cid, result="scheduled")
        self.notice_tasks[cid] = self.h["_background_task"](
            self.drain_notices(cid), service=True
        )

    async def drain_notices(self, cid):
        """One immediate worker per group; retries only pending, unattempted work."""
        retry_delays = (2, 5, 15)
        stalled = 0
        try:
            context = SimpleNamespace(
                bot=self.h["application"].bot,
                job=SimpleNamespace(data={"chat_id": cid}),
            )
            while self.mode(cid) != "OFF":
                await self.records.restore_notices(context.bot, cid)
                def remaining():
                    return [
                        event for event in (self.state() or {}).get("events", [])
                        if event["chat_id"] == cid and not event.get("notice_closed")
                    ]
                pending = remaining()
                if not pending:
                    return
                before = {str(event.get("incident_id", event["message_id"])) for event in pending}
                self.trace("notification_queue", cid, result="processing", pending=len(pending))
                try:
                    await self.notify_job(context)
                except Exception as exc:
                    self.trace("notification_queue", cid, result="worker_failed", error=api_failure(exc))
                pending = remaining()
                if not pending:
                    if await self.records.restore_notices(context.bot, cid):
                        continue
                    return
                after = {str(event.get("incident_id", event["message_id"])) for event in pending}
                if before - after:
                    stalled = 0
                    continue
                if stalled >= len(retry_delays):
                    self.trace("notification_queue", cid, result="pending_review retained", pending=len(pending))
                    return
                delay = retry_delays[stalled]
                stalled += 1
                self.trace("notification_queue", cid, result="retry_before_delivery", delay_s=delay)
                await asyncio.sleep(delay)
        finally:
            self.notice_tasks.pop(cid, None)

    def restore_pending_notices(self):
        state = self.state()
        if state:
            for cid in {
                e["chat_id"] for e in state["events"] if not e.get("notice_closed")
            } | {cid for ref in self.records.metadata() if ref.get("notice_ids", "|") != "||" and len(ref.get("notice_ids", ""))>2 for cid in ref["groups"]}:
                self.arm_notice(cid)

    async def notify_job(self, context):
        from protection_console import fully_processed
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
            quiet = [event for event in pending if not self.critical_notice(event.get("status"), event.get("reason"))]
            for event in quiet:
                event["notice_closed"] = True
            if quiet:
                self.h["save_state"](sync=True)
            pending = [event for event in pending if not event.get("notice_closed")]
            if not pending:
                return
            humans, bots = {}, set()
            excluded = set()
            for uid in {int(value) for value in self.h.get("BOT_OWNER_IDS", ())} | {int(value) for value, grant in self.h["_admin_delegates"]().items() if str(value).isdigit() and grant.get("active")} | {int(value) for value, grant in self.console.grants().items() if str(value).isdigit() and isinstance(grant, dict) and grant.get("active")}:
                if await self.console.may(context.bot, uid, cid, "decide"):
                    humans[uid] = SimpleNamespace(id=uid, is_bot=False)
                else:
                    excluded.add(uid)
                    self.trace("notification", cid, recipient=uid, result="excluded_decide_scope")
            listed = list(humans.values())
            events = pending[:5]
            plan = {}
            for event in events:
                for uid in sorted(humans):
                    if event.get("notice_attempts", {}).get(str(uid)) in (None, "retryable"):
                        event.setdefault("notice_attempts", {})[str(uid)] = "pending"
                        plan.setdefault(uid, []).append(event)
            if plan and not await self.persist(context.bot, wait_remote=False):
                self.trace("notification", cid, result="local_checkpoint_failed")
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
                    if not (await self.console.may(context.bot, uid, cid, "decide")):
                        revoked.add(uid)
                        event["notice_attempts"][str(uid)] = "revoked"
                        continue
                    if not incident:
                        event["notice_attempts"][str(uid)] = "source_unavailable"
                        continue
                    if event.get("notice_closed") or self.review_result_ready(incident):
                        event["notice_closed"] = True
                        event["notice_attempts"][str(uid)] = "cancelled"
                        continue

                    async def send(**kwargs):
                        if self.mode(cid) == "OFF" or not (await self.console.may(context.bot, uid, cid, "decide")):
                            return None
                        if self.mode(cid) == "OFF" or (
                            self.review_result_ready(incident)
                            or event.get("notice_closed")
                        ):
                            return None
                        text, _ = self.review_message([iid])
                        keyboard = await self.review_controls_for(context.bot,uid,incident)
                        if incident.get("forward_reported_at"):
                            text = "<b>🟠 بلاغ إشرافي يتطلب مراجعة</b>\n" + text
                        started = time.perf_counter()
                        if self.case_visual_required(incident,self.incident_sample(incident) or {}):
                            attached = await self.send_review_photo(context.bot, uid, incident)
                            text += "\n\n" + ("القرينة المرئية مرفقة في الرسالة السابقة." if attached else "القرينة المرئية غير متاحة؛ راجع الأصل قبل الاعتماد.")
                        sent = await context.bot.send_message(
                            text=text,
                            reply_markup=keyboard,
                            disable_web_page_preview=True,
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
                        incident.setdefault("notice_accepted_at", time.time())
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
                        failure = api_failure(exc)
                        definitive = failure in (
                            "recipient_blocked_bot", "recipient_has_not_started_bot",
                            "chat_not_found", "Forbidden", "BadRequest", "RetryAfter",
                        )
                        event["notice_attempts"][str(uid)] = (
                            "retryable" if failure == "RetryAfter" else ("not_delivered" if definitive else "failed_or_uncertain")
                        )
                        event.setdefault("notice_errors", {})[str(uid)] = failure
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
                attempts = event.get("notice_attempts", {})
                incident = state.get("incidents", {}).get(event.get("incident_id", self.incident_id(cid, event["message_id"])))
                # No eligible recipient: retain pending for bounded worker retries.
                # A send rejected by Telegram is distinguishable from a timeout;
                # unknown/pending attempts must never be resent blindly.
                event["notice_closed"] = bool(incident and self.review_result_ready(incident)) or bool(humans and all(attempts.get(str(uid)) in ("sent", "acknowledged") for uid in humans))
                if not any(value == "sent" for value in attempts.values()):
                    self.trace("notification", cid, event["message_id"],
                               result="not_confirmed", eligible=len(humans),
                               attempts=len(attempts))
            self.trace(
                "notification_summary",
                cid,
                listed=len(listed),
                eligible=len(humans),
                excluded_bots=len(bots),
                excluded_roles=len(revoked | excluded),
                **counts,
            )
            await self.persist(context.bot, wait_remote=False)

    async def diagnose_group(self, update, context):
        """Read-only live check. Never changes group policy or moderates content."""
        chat, user, msg = update.effective_chat, update.effective_user, update.effective_message
        if not chat or not msg or chat.type not in ("group", "supergroup") or not user:
            return
        try:
            member = await context.bot.get_chat_member(chat.id, user.id)
            permitted = self.h["_is_bot_owner"](user.id) or getattr(member, "status", None) in (
                "administrator", "creator", "owner")
        except Exception:
            permitted = self.h["_is_bot_owner"](user.id)
        if not permitted:
            notice = await msg.reply_text("🛡️ OK | هذا الأمر مخصص للمشرفين المخولين فقط.")
            async def cleanup():
                await asyncio.sleep(30)
                for m in (msg, notice):
                    try: await m.delete()
                    except Exception: pass
            context.application.create_task(cleanup())
            return
        state = self.state()
        settings = (state or {}).get("groups", {}).get(str(chat.id), {})
        configured = settings.get("mode", "OFF") if isinstance(settings, dict) else "OFF"
        effective = self.mode(chat.id)
        armed = chat.id in self.armed
        locked = bool(self.h["_release_locked"]())
        bot_member_status = "غير معروف"
        delete = restrict = False
        try:
            me = await context.bot.get_me()
            bot_member = await context.bot.get_chat_member(chat.id, me.id)
            bot_member_status = str(getattr(bot_member, "status", "غير معروف"))
            delete = bool(getattr(bot_member, "can_delete_messages", False))
            restrict = bool(getattr(bot_member, "can_restrict_members", False))
        except Exception as exc:
            self.trace("diagnostic", chat.id, result="permissions_lookup_failed", error=type(exc).__name__)
        labels = {"OFF": "🔴 متوقفة", "MONITOR": "🟡 مراقبة فقط", "ENFORCE": "🟢 حماية فعلية"}
        blockers = []
        if not state or not state.get("enabled"):
            blockers.append("التفعيل العام متوقف")
        if state and state.get("emergency_stop"):
            blockers.append("إيقاف الطوارئ مفعل")
        if locked:
            blockers.append("قفل الإصدار يمنع الرصد")
        if configured == "OFF":
            blockers.append("المجموعة غير مفعلة")
        if configured == "ENFORCE" and not armed:
            blockers.append("وضع التنفيذ غير مسلح لهذه المجموعة")
        if bot_member_status not in ("administrator", "creator", "owner"):
            blockers.append("البوت ليس مشرفاً في المجموعة")
        elif not delete or not restrict:
            blockers.append("صلاحيات الحذف أو التقييد غير مكتملة")
        blockers_text = "\n".join("• " + item for item in blockers) if blockers else "✅ لم يظهر مانع في الإعدادات والصلاحيات"
        notice = await msg.reply_text(
            "🛡️ OK | فحص الحماية المباشر\n"
            "━━━━━━━━━━━━\n"
            f"📍 المجموعة: {chat.title or chat.id}\n"
            f"⚙️ الإعداد المحفوظ: {labels.get(configured, configured)}\n"
            f"🔎 الوضع الفعلي: {labels.get(effective, effective)}\n"
            f"🔐 الاستعداد للتنفيذ: {'نعم' if armed else 'لا'}\n"
            f"👮 حالة البوت: {'مشرف' if bot_member_status in ('administrator', 'creator', 'owner') else 'غير مؤكد'}\n"
            f"🗑️ حذف الرسائل: {'✅' if delete else '❌'}\n"
            f"🚫 تقييد الأعضاء: {'✅' if restrict else '❌'}\n"
            "━━━━━━━━━━━━\n"
            f"📋 التشخيص:\n{blockers_text}",
            reply_markup=self.h["InlineKeyboardMarkup"]([[self.h["InlineKeyboardButton"](
                "📨 مركز الدعم التقني", url=f"https://t.me/{me.username}?start=ok_support")]]) if getattr(locals().get("me"), "username", None) else None,
        )
        async def cleanup_success():
            await asyncio.sleep(30)
            for m in (msg, notice):
                try: await m.delete()
                except Exception: pass
        context.application.create_task(cleanup_success())
        self.trace("diagnostic", chat.id, result="read_only", configured=configured,
                   effective=effective, armed=armed, delete=delete, restrict=restrict,
                   blockers=len(blockers))

    async def admit_analysis(self, bot, item, *, media=False):
        queue = self.media_queue if media else self.queue
        attr = "media_worker" if media else "worker"
        drain = self.drain_media if media else self.drain
        def ensure_worker():
            task = getattr(self, attr)
            if task is None or task.done():
                setattr(self, attr, self.h["_background_task"](drain(bot), service=True))
        if queue.full():
            now = time.monotonic()
            if now - self.queue_pressure_at.get(attr, -1000) >= 10:
                self.queue_pressure_at[attr] = now
                self.trace("queue_pressure", item[0], item[2], queue=attr, depth=queue.qsize(), result="waiting_for_capacity")
            ensure_worker()
        # The existing limits are memory safeguards, not a permission to drop.
        await queue.put(item)
        if not media:
            self.analysis_wakeup.set()
        ensure_worker()

    async def intake(self, update, context):
        """Bounded admission; overload waits for space rather than silently dropping."""
        try:
            message, user, chat = (
                update.effective_message,
                update.effective_user,
                update.effective_chat,
            )
            if (message and chat and getattr(message, "edit_date", None)
                    and (chat.id, message.message_id, message.edit_date) not in self.seen):
                key = f"{chat.id}:{message.message_id}"
                old = self.security_index.pop(key, None)
                if old:
                    self._unindex_security_record(key, old)
                self.sources.pop(key, None)  # an edit may now be excluded from intake
                index = getattr(self, "observations", None)
                if index is not None and index.bind(self.state()) and index.remove(key):
                    self.observation_changed(urgent=True)
            if (
                not message
                or (not user and not getattr(message, "sender_chat", None))
                or chat.type not in ("group", "supergroup")
                or chat.id == self.h.get("TG_BACKUP_CHAT_ID")
                or self.mode(chat.id) == "OFF"
                or self.h["_release_locked"]()
                or self.service_message(message)
                or (user and user.id == getattr(context.bot, "id", None))
            ):
                if message and chat:
                    self.trace("intake", chat.id, message.message_id, result="skipped",
                               reason="protection_off" if self.mode(chat.id) == "OFF" else
                               "release_locked" if self.h["_release_locked"]() else "excluded_update")
                return
            sender = getattr(message, "sender_chat", None)
            # These checks run before content extraction, OCR, indexing, or any
            # classifier work. Official bot posts are excluded by bot identity
            # and the existing publication association, never by message text.
            if sender and sender.id == chat.id:
                self.trace("intake", chat.id, message.message_id, result="skipped", reason="official_sender_chat")
                return
            if (chat.id, message.message_id) in self.h["message_to_campaign"]:
                self.trace("intake", chat.id, message.message_id, result="skipped", reason="published_campaign")
                return
            if getattr(message, "text", "") in ("ok", "ok25s") or (
                getattr(message, "text", "") or ""
            ).startswith("/"):
                self.trace("intake", chat.id, message.message_id, result="skipped", reason="excluded_command")
                return
            if user:
                role_started = time.perf_counter()
                trusted = await self._trusted_source_status(
                    context.bot, chat.id, user, sender
                )
                role_ms = (time.perf_counter() - role_started) * 1000
                self.measurements.add("intake_role_lookup", role_ms)
                if role_ms >= 1000:
                    self.trace("intake_delay", chat.id, message.message_id, phase="role_lookup", duration_ms=round(role_ms))
                # Unknown role may be classified for review. _apply_classified
                # verifies the member again before allowing enforcement.
                if trusted is True:
                    self.trace("intake", chat.id, message.message_id, result="skipped", reason="trusted_sender")
                    return
                if trusted is None:
                    self.trace("intake", chat.id, message.message_id, result="sender_role_unverified")
            else:
                # A channel post has no restrictable member identity. Do not
                # infer a human author or take an automatic punitive action.
                self.trace("intake", chat.id, message.message_id, result="skipped", reason="no_member_identity")
                return
            key = (chat.id, message.message_id, getattr(message, "edit_date", None))
            if key in self.seen:
                self.trace("intake", chat.id, message.message_id, result="skipped", reason="duplicate_update")
                return
            sample = content(message)
            self.remember_source(message, chat.id, user, sender, sample)
            behavior = self.observe_behavior(
                sample, chat.id, user.id, message.message_id
            )
            if behavior:
                sample["behavioral_policy"] = behavior
            sample["coded_ad_pattern"] = adaptive.coded_ad_pattern(sample.get("text", ""))
            sample["repeated_coded_campaign"] = self.observe_coded_campaign(
                sample, chat.id, user.id if user else 0,
                getattr(sender, "id", None),
            )
            self.seen[key] = time.monotonic()
            while len(self.seen) > 2048:
                self.seen.popitem(last=False)
            # Standalone symbols are not content evidence; keep flood detection above.
            body = sample.get("text", "").strip()
            if (not behavior and body and not sample.get("attachments") and not sample.get("links")
                    and not any(ch.isalnum() for ch in body)
                    and not getattr(message, "entities", None)):
                self.trace("intake", chat.id, message.message_id, result="skipped", reason="standalone_symbols")
                return
            sample["sender_kind"] = (
                "channel"
                if sender
                else ("bot" if getattr(user, "is_bot", False) else "user")
            )
            sample["sender_chat_id"] = sender.id if sender else None
            received = time.monotonic()
            task = (chat.id, user.id if user and not sender else 0,
                    message.message_id, sample, self.generation, received)
            await self.admit_analysis(context.bot, task)
            media_refs = media_analysis.file_refs(message)
            if media_refs:
                await self.admit_analysis(context.bot, (*task, media_refs[0]), media=True)
        except Exception as exc:
            # Full queue/unavailable content/analysis errors never punish anyone.
            self.h["logger"].warning(
                "protection_intake_failed_open error=%s", type(exc).__name__
            )
            self.trace("intake_error", getattr(update.effective_chat, "id", 0),
                       getattr(update.effective_message, "message_id", 0), error=type(exc).__name__)

    async def drain(self, bot):
        # Rolling parallelism, not batches that hold all four slots until the
        # slowest message finishes. Preserve per-sender order and bounded work.
        active = {}
        wake = None
        async def work(item, lock):
            cid, uid, mid, sample, *_ = item
            try:
                async with lock:
                    await self.process(bot, *item)
            except Exception as exc:
                self.h["logger"].warning("protection_analysis_failed_open error=%s", type(exc).__name__)
                self.trace("analysis_error", cid, mid, error=type(exc).__name__)
            finally:
                self.queue.task_done()
        try:
            while active or not self.queue.empty():
                while len(active) < 4 and not self.queue.empty():
                    item = self.queue.get_nowait()
                    cid, uid, _, sample, *_ = item
                    key = (cid, uid or sample.get("sender_chat_id"))
                    lock = self.sender_work.setdefault(key, asyncio.Lock())
                    active[asyncio.create_task(work(item, lock))] = key
                if not active:
                    break
                self.analysis_wakeup.clear()
                if len(active) < 4:
                    wake = asyncio.create_task(self.analysis_wakeup.wait())
                done, _ = await asyncio.wait(set(active) | ({wake} if wake else set()),
                                             return_when=asyncio.FIRST_COMPLETED)
                if wake:
                    if not wake.done():
                        wake.cancel()
                    await asyncio.gather(wake, return_exceptions=True)
                    wake = None
                for task in done.intersection(active):
                    key = active.pop(task)
                    # Consume exceptions before replenishing; work logs its errors.
                    await task
                    if key not in active.values():
                        self.sender_work.pop(key, None)
        finally:
            cleanup = list(active) + ([wake] if wake else [])
            for task in cleanup:
                task.cancel()
            if cleanup:
                await asyncio.gather(*cleanup, return_exceptions=True)
            self.sender_work.clear()

    async def drain_media(self, bot):
        """Slow, fail-open media path; never blocks publishing or text moderation."""
        while not self.media_queue.empty():
            cid, uid, mid, sample, generation, received, ref = self.media_queue.get_nowait()
            started = time.perf_counter()
            try:
                if (generation != self.generation or self.mode(cid) == "OFF"
                        or self.h["_release_locked"]()):
                    continue
                remote = await bot.get_file(ref["file_id"])
                size = getattr(remote, "file_size", None)
                if size is not None and size > media_analysis.MAX_DOWNLOAD_BYTES:
                    continue
                payload = await remote.download_as_bytearray()
                if len(payload) > media_analysis.MAX_DOWNLOAD_BYTES:
                    continue
                media_key = (hashlib.sha256(payload).digest(), ref["kind"], ref["mime_type"])
                cached = self.media_cache.get(media_key)
                if cached and time.monotonic() - cached[0] < 600:
                    result = copy.deepcopy(cached[1])
                    self.media_cache.move_to_end(media_key)
                else:
                    result = await asyncio.to_thread(
                        media_analysis.analyze_bytes, bytes(payload), ref["kind"], ref["mime_type"]
                        , include_visual=semantic_analysis.free_moderation_enabled()
                    )
                    if result.get("status") == "analyzed":
                        self.media_cache[media_key] = (time.monotonic(), copy.deepcopy(result))
                        while len(self.media_cache) > 16:
                            self.media_cache.popitem(last=False)
                # Do not retain bytes or Telegram file identifiers in the index.
                ocr = result.get("ocr_text", "")[:8192]
                enriched = copy.deepcopy(sample)
                enriched["ocr_text"] = ocr
                enriched["media_analysis_status"] = result.get("status", "unknown")
                enriched["ocr_status"] = result.get("ocr_status", "unknown")
                enriched["ocr_complete"] = result.get("ocr_complete", False)
                enriched["analysis_text"] = "\n".join(
                    x for x in (sample.get("text", ""), ocr) if x
                )[:8192]
                enriched["visual_hashes"] = list(result.get("visual_hashes", ()))[:3]
                enriched["normalized"] = compact(enriched["analysis_text"])
                enriched["terms"] = sorted(set(normalize(enriched["analysis_text"]).split()))[:128]
                enriched["links"] = sorted(set(
                    list(enriched.get("links", ())) +
                    re.findall(r"https?://[^\s<>]+|@[A-Za-z0-9_]{3,}", ocr, re.I)
                ))
                # Recompute the content identity with normalized extracted text and
                # perceptual hash; IDs and the sender are excluded from matching.
                enriched["attachments"] = [
                    item for item in enriched.get("attachments", ())
                    if not item.startswith(("photo:", "video:", "animation:", "document:", "sticker:", "video_note:"))
                ] + ["visual:" + value for value in enriched["visual_hashes"]]
                enriched["fingerprint"] = hashlib.sha256(
                    (compact(enriched["analysis_text"]) + "|" + "|".join(enriched["attachments"])).encode()
                ).hexdigest()
                enriched["exact_fingerprint"] = hashlib.sha256(json_bytes([
                    enriched["normalized"], enriched["attachments"], enriched["links"]
                ])).hexdigest()
                enriched["source_fingerprint"] = sample["source_fingerprint"]
                key = f"{cid}:{mid}"
                source = self.sources.get(key)
                if (generation != self.generation or self.mode(cid) == "OFF"
                        or self.h["_release_locked"]() or not source
                        or source.get("proof") != sample["source_fingerprint"]):
                    continue  # A stale OCR result cannot overwrite an edit/new decision.
                record = self.security_index.get(key)
                if record and record.get("source", {}).get("proof") == sample["source_fingerprint"]:
                    self._unindex_security_record(key, record)
                    indexed = copy.deepcopy(enriched)
                    indexed["text"] = indexed.get("text", "")[:4096]
                    record["sample"] = indexed
                    record["source"]["proof"] = enriched["source_fingerprint"]
                    profile = adaptive.features(enriched["analysis_text"])
                    record["topics"] = sorted(set(profile.get("categories", ())) | set(profile.get("signals", ())))
                    self.security_exact.setdefault(enriched["exact_fingerprint"], set()).add(key)
                    for topic in record["topics"]:
                        self.security_topics.setdefault(topic, set()).add(key)
                self.trace("media_analysis", cid, mid,
                           status=result.get("status", "unknown"),
                           frames=result.get("frames", 0),
                           ocr=bool(ocr), ocr_status=result.get("ocr_status", "unknown"),
                           ocr_errors=",".join(result.get("ocr_errors", ())),
                           ocr_chars=len(ocr), ocr_words=len(ocr.split()),
                           ocr_arabic_chars=sum("\u0600" <= c <= "\u06ff" for c in ocr),
                           visual_hashes=len(enriched["visual_hashes"]))
                if result.get("status") in ("analyzed", "partial"):
                    # Text/caption may already have closed this exact incident
                    # before OCR completed. Enrichment must never create a second
                    # penalty for the same Telegram message.
                    base = self.incident_id(cid, mid)
                    state = self.state() or {}
                    iid = state.get("message_incidents", {}).get(base, base)
                    closed = state.get("incidents", {}).get(iid, {})
                    if not closed.get("decision") and not closed.get("context_resolution_saved"):
                        await self.process(bot, cid, uid, mid, enriched, generation, received)
                        if semantic_analysis.free_moderation_enabled() and self.current_proof(cid, mid, enriched, generation):
                            # No photo bytes in persistent state, archive, logs, or text queue.
                            # The text/OCR gate prevents suspected CSAM from reaching the API.
                            context_text = enriched.get("analysis_text", "")
                            if semantic_analysis.free_visual_child_hold(context_text):
                                self.trace("free_ai", cid, mid, modality="image", result="child_safety_local_hold")
                            else:
                                images = result.get("moderation_images", ())
                                if not images and result.get("frames") == 1:
                                    jpeg = await asyncio.to_thread(media_analysis.prepare_moderation_jpeg, bytes(payload))
                                    images = [jpeg] if jpeg else []
                                if not images:
                                    self.trace("free_ai", cid, mid, modality="image", result="no_moderation_frame")
                                for jpeg in images[:media_analysis.MAX_FRAMES]:
                                    await self.apply_visual_moderation(bot, cid, uid, mid, enriched, generation, received, jpeg)
            except Exception as exc:
                self.h["logger"].warning("حماية_وسائط_فشل_مفتوح | المجموعة=%s | السبب=%s", cid, api_failure(exc))
                self.trace("media_analysis", cid, mid, status="analysis_failed_open", error=type(exc).__name__)
            finally:
                self.measurements.add("media_analysis", (time.perf_counter() - started) * 1000)
                self.media_queue.task_done()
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

    async def api(self, method, guard, *, _review_diagnostic=None, **kwargs):
        RetryAfter = self.h["RetryAfter"]

        for attempt in range(2):
            delay = max(0, self.next_api_at - time.monotonic())
            if _review_diagnostic is not None and delay > 5:
                _review_diagnostic.update(reason="telegram_rate_limited", retry_after=delay)
                return False
            await asyncio.sleep(delay)
            self.measurements.add("telegram_wait", delay * 1000)
            if not await guard():
                if _review_diagnostic is not None:
                    _review_diagnostic["reason"] = "execution_guard_changed"
                return False
            try:
                started = time.perf_counter()
                try:
                    result = await method(**kwargs)
                finally:
                    self.measurements.add(
                        "telegram_action_api", (time.perf_counter() - started) * 1000
                    )
                if result is not True and _review_diagnostic is not None:
                    _review_diagnostic["reason"] = "telegram_returned_false"
                return result is True
            except RetryAfter as exc:
                seconds = (
                    exc.retry_after.total_seconds()
                    if hasattr(exc.retry_after, "total_seconds")
                    else float(exc.retry_after)
                )
                self.next_api_at = time.monotonic() + max(seconds, 1.1)
                if _review_diagnostic is not None:
                    _review_diagnostic.update(reason="telegram_rate_limited", retry_after=seconds)
                if attempt:
                    return False
        return False

    async def process(self, bot, cid, uid, mid, sample, generation, received):
        started = time.perf_counter()
        self.trace("analysis_start", cid, mid, queue_ms=round(max(0, time.monotonic()-received)*1000, 1))
        if (
            generation != self.generation
            or self.mode(cid) == "OFF"
            or self.h["_release_locked"]()
        ):
            self.trace("analysis_skip", cid, mid, reason=("stale_generation" if generation != self.generation else
                       "protection_off" if self.mode(cid) == "OFF" else "release_locked"))
            return
        if time.monotonic() - received > 90:
            self.trace("analysis_delayed", cid, mid, queue_ms=round((time.monotonic()-received)*1000), result="continue_with_proof_validation")
        if not self.current_proof(cid, mid, sample, generation):
            self.trace("analysis_skip", cid, mid, reason="source_proof_changed_or_missing")
            return
        state = self.state()
        actor = ("user", uid) if uid else ("channel", sample.get("sender_chat_id"))
        fpkey = (cid, actor, sample["fingerprint"])
        repeated = time.monotonic() - self.fingerprints.get(fpkey, float("-inf")) < 45
        self.fingerprints[fpkey] = time.monotonic()
        while len(self.fingerprints) > 2048:
            self.fingerprints.popitem(last=False)
        knowledge = self.knowledge()
        knowledge_index = self.durable_knowledge_index(state, knowledge)
        knowledge = await self.auto_knowledge_view(bot, sample, knowledge)
        if not self.current_proof(cid, mid, sample, generation):
            self.trace("analysis_skip", cid, mid, reason="source_proof_changed_or_missing")
            return
        self.schedule_auto_archive(bot)
        rules = {
            key: state["models"][key]
            for key in knowledge_index["rule_keys"]
            if key in state["models"]
        }
        try:
            expanded, knowledge = await self.records.classification_view(bot, sample, rules, knowledge)
            if expanded is not rules:
                rules = expanded
                knowledge_index = adaptive.build_fingerprint_index(rules, knowledge.get("entries", {}))
        except Exception as exc:
            self.trace("analysis_error", cid, mid, phase="archive_view", error=type(exc).__name__)
            await self._apply_classified(bot, cid, uid, mid, sample, generation,
                Verdict("suspect", "archived pattern requires verified recall"), time.perf_counter())
            return
        analysed = time.perf_counter()
        behavior = sample.get("behavioral_policy")
        if behavior:
            verdict = Verdict("confirmed", behavior["reason"])
        else:
            verdict = await asyncio.to_thread(
                classify, sample, rules, cid, repeated, knowledge, knowledge_index
            )
        archive_hold = verdict.reason in ("archived pattern requires verified recall", "archived correction requires review",
                                           "accepted exact weak context; no new danger")
        if verdict.level in ("safe", "suspect") and not behavior and not archive_hold:
            semantic_text = sample.get("analysis_text") or sample.get("text", "")
            if semantic_analysis.should_analyze(
                semantic_text, sample, verdict.reason, repeated
            ):
                signal = await asyncio.to_thread(
                    semantic_analysis.review_signal, semantic_text
                )
                confirmed_category = semantic_analysis.corroborated_enforcement_overlay(
                    verdict.level, verdict.reason, signal, semantic_text
                )
                if confirmed_category:
                    verdict = Verdict(
                        "confirmed",
                        f"corroborated semantic {confirmed_category} solicitation",
                        adaptive.context_model_key(confirmed_category),
                    )
                elif verdict.level == "safe":
                    category = semantic_analysis.review_only_overlay(
                        verdict.level, verdict.reason, signal
                    )
                    if category:
                        verdict = Verdict("suspect", f"semantic_review:{category}")
        if verdict.level == "safe" and sample.get("repeated_coded_campaign") is True:
            verdict = Verdict("suspect", "repeated_cross_sender_coded_promotion")
        fragment_key = (cid, actor)
        fragments = [
            (stamp, msg, body, proof)
            for stamp, msg, body, proof in self.fragments.get(fragment_key, [])
            if time.monotonic() - stamp <= 45 and msg != mid
            and self.context_sources_valid(cid, uid, [{"message_id": msg, "proof": proof}], generation)
        ]
        body = (sample.get("analysis_text") or sample.get("text", ""))[:2048]
        if body.strip():
            fragments.append((time.monotonic(), mid, body, sample["source_fingerprint"]))
        fragments = fragments[-3:]
        self.fragments[fragment_key] = fragments
        self.fragments.move_to_end(fragment_key)
        while len(self.fragments) > 256:
            self.fragments.popitem(last=False)
        current_profile = adaptive.features(body)
        protected_chain = any(adaptive.features(previous)["protected"] and
                              "warning" in adaptive.features(previous)["signals"]
                              for _, previous_mid, previous, _ in fragments if previous_mid != mid)
        car_discussion = ("cars" in current_profile["signals"] and not current_profile["strong"])
        if (len(fragments) > 1 and not archive_hold and not current_profile["protected"] and not car_discussion
                and not set(current_profile["signals"]) & {"warning", "question"}
                and (verdict.level in ("safe", "suspect") or protected_chain)):
            # normalized() removes control characters; explicit spaces prevent
            # the last word of one message merging with the next message.
            joined = " \n ".join(piece for _, _, piece, _ in fragments)
            combined = content(SimpleNamespace(text=joined))
            context = await asyncio.to_thread(
                classify, combined, rules, cid, False, knowledge, knowledge_index
            )
            # Some lexical features infer "contact" from an intimate phrase.
            # A new cross-message sanction needs an actual independent request
            # or contact channel, not that inferred feature alone.
            independent_contact = bool(re.search(
                r"[@＠]\s*[A-Za-z0-9_]{3,}|https?://|(?<!\d)(?:\+?\d[\s().-]*){9,15}(?!\d)", joined)) or bool(re.search(
                r"(?<!\w)(?:راسلني|راسلوني|كلمني|يكلمني|تواصل|للتواصل|للطلب|واتساب|واتس)(?!\w)", adaptive.normalized(joined)))
            combined_signals = set(adaptive.features(joined)["signals"])
            direct_funding = {"investment_solicitation", "payment", "guarantee"} <= combined_signals
            if (context.level == "confirmed" and context.model in {
                    adaptive.context_model_key(category) for category in ("medical", "financial", "sexual", "promotion")}
                    and context.reason != "explicit directed sexual abuse" and not independent_contact and not direct_funding):
                context = Verdict("suspect", "fragmented_context_needs_independent_evidence", context.model)
            if context.level in ("suspect", "confirmed") or protected_chain:
                # Preserve both confirmation and its enforceable model. An
                # untrusted similarity cue still stays suspect in classify().
                verdict = Verdict("safe", "protective discussion context") if protected_chain else context
                sample = {
                    **sample,
                    "analysis_text": joined,
                    "normalized": combined["normalized"], "terms": combined["terms"],
                    "links": sorted(set(combined["links"]) | set(sample.get("links", ()))),
                    "context": [piece for _, _, piece, _ in fragments],
                    "context_message_ids": [message for _, message, _, _ in fragments],
                    "context_evidence": [{"message_id": message, "proof": proof}
                                         for _, message, _, proof in fragments],
                }
                # Learn the whole proved advertisement, never a bare contact
                # fragment under its old exact fingerprint.
                sample["fingerprint"] = hashlib.sha256((sample["normalized"] + "|" + "|".join(sample.get("attachments", ()))).encode()).hexdigest()
                sample["exact_fingerprint"] = hashlib.sha256(json_bytes([
                    sample["normalized"], sample.get("attachments", []), sample["links"]])).hexdigest()
        self.measurements.add("analysis", (time.perf_counter() - analysed) * 1000)
        free_text = sample.get("analysis_text") or sample.get("text", "")
        # Keep suspected child-safety text local; never submit to remote moderation.
        if verdict.level == "safe" and semantic_analysis.free_child_safety_hold(free_text):
            verdict = Verdict("suspect", "child_safety_local_review")
        if verdict.level == "safe" and sample.get("media_analysis_status") == "partial":
            self.trace("media_analysis", cid, mid, status="partial_ocr_no_independent_signal")
        if verdict.level == "safe":
            self.trace("classification", cid, mid, level="safe", reason=verdict.reason or "no_actionable_context",
                       scope="text", media_status=sample.get("media_analysis_status", "not_analyzed"))
            self.diagnose_safe(cid, mid, sample)
        else:
            if verdict.model and verdict.model in rules and verdict.model not in state["models"]:
                sample = {**sample, "rule_snapshot": copy.deepcopy(rules[verdict.model])}
            await self._apply_classified(bot, cid, uid, mid, sample, generation, verdict, started)
        # Already-confirmed local violations never enter this queue.
        if not behavior and not archive_hold and semantic_analysis.free_moderation_candidate(verdict.level, verdict.reason, free_text):
            self.enqueue_free_ai(bot, cid, uid, mid, sample, generation, received, verdict)

    def current_proof(self, cid, mid, sample, generation):
        source = self.sources.get(f"{cid}:{mid}")
        return (generation == self.generation and self.mode(cid) != "OFF"
                and not self.h["_release_locked"]() and source is not None
                and source.get("generation") == generation
                 and source.get("proof") == sample.get("source_fingerprint")
                 and self.context_sources_valid(cid, source.get("user_id"), sample.get("context_evidence", ()), generation,
                     parent_id=(self.state() or {}).get("message_incidents", {}).get(self.incident_id(cid, mid), self.incident_id(cid, mid))))

    def enqueue_free_ai(self, bot, cid, uid, mid, sample, generation, received, verdict):
        if not self.current_proof(cid, mid, sample, generation):
            self.trace("free_ai", cid, mid, result="skipped", reason="source_proof_changed_or_missing")
            return
        # Reserve 32 places for locally suspicious messages during bursts.
        if self.free_ai_queue.full() or (verdict.level == "safe" and self.free_ai_queue.qsize() >= 64):
            self.free_ai_diagnostic(cid, mid, "queue_full")
            return
        text = sample.get("analysis_text") or sample.get("text", "")
        text_hash = hashlib.sha256(text.encode("utf-8")).digest()
        seen_key = (cid, mid, sample["source_fingerprint"], text_hash, generation)
        now = time.monotonic()
        while self.free_ai_seen and (len(self.free_ai_seen) >= 2048
                or now - next(iter(self.free_ai_seen.values())) > 600):
            self.free_ai_seen.popitem(last=False)
        if seen_key in self.free_ai_seen:
            return
        self.free_ai_serial += 1
        self.free_ai_queue.put_nowait((0 if verdict.level == "suspect" else 1,
            self.free_ai_serial, (cid, uid, mid, copy.deepcopy(sample), generation, received, verdict)))
        self.free_ai_seen[seen_key] = now
        if self.free_ai_worker is None or self.free_ai_worker.done():
            self.free_ai_worker = self.h["_background_task"](self.drain_free_ai(bot), service=True)

    def free_ai_diagnostic(self, cid, mid, status):
        now = time.monotonic()
        if now - self.free_ai_last_diagnostic >= 30:
            self.free_ai_last_diagnostic = now
            self.trace("free_ai", cid, mid, result=status, local_protection="continues")

    def free_ai_success(self, cid, mid, modality, status, flagged):
        now = time.monotonic()
        flagged_metadata = flagged if isinstance(flagged, dict) else {}
        review_signal = bool(flagged)
        sexual_score = None
        if isinstance(flagged, dict):
            review_signal = any(not key.startswith("_") for key in flagged)
            sexual_score = flagged.get("_scores", {}).get("sexual", flagged.get("sexual"))
            flagged = flagged.get("_provider_flagged", bool(flagged) and not flagged.get("_review_only"))
        # First successful live request is visible even if the input is clean;
        # subsequent clean calls are sampled. Flagged results remain visible.
        if review_signal or (status == "ok" and now - self.free_ai_last_success.get(modality, float("-inf")) >= 30):
            self.free_ai_last_success[modality] = now
            self.trace("free_ai", cid, mid, modality=modality, result=status, flagged=bool(flagged),
                       review_signal=review_signal, sexual_score=sexual_score,
                       sexual_flagged=flagged_metadata.get("_sexual_flagged"),
                       review_only=flagged_metadata.get("_review_only", False))

    async def apply_visual_moderation(self, bot, cid, uid, mid, sample, generation, received, jpeg):
        if not self.current_proof(cid, mid, sample, generation) or time.monotonic() - received > 90:
            return
        text = sample.get("analysis_text") or sample.get("text", "")
        if semantic_analysis.free_visual_child_hold(text):
            # Never upload a known/suspected child-safety case. Do not make
            # automatic accusations, copy the image, or apply a sanction here.
            self.trace("free_ai", cid, mid, modality="image", result="child_safety_local_hold")
            return
        state = self.state() or {}
        base = self.incident_id(cid, mid)
        current = state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base), {})
        if current.get("decision") or current.get("cancelled"):
            return
        store = self.knowledge()
        # Explicit safe/corrected knowledge trumps a later provider result.
        # An archive miss for an existing pattern is review-only, never a sanction.
        view = await self.auto_knowledge_view(bot, sample, store)
        profile = adaptive.features(text)
        correction = auto_knowledge_match(sample, profile, view, correction_only=True)
        if (correction or adaptive.positive_match(sample, profile, view.get("entries", {}))
                or not self.current_proof(cid, mid, sample, generation)):
            return
        archive_key = auto_knowledge_key(sample)
        unresolved_archive = bool(archive_page_for(view, archive_key)
            and archive_key not in view.get("auto_entries", {}) and archive_key not in view.get("auto_archive_overrides", {}))
        status, flags = await self.free_ai.scan_image(jpeg, text)
        if status not in ("ok", "cached"):
            # Make image API failures visible in the operational diagnostics;
            # never silently present an unscanned image as a clean verdict.
            self.free_ai_diagnostic(cid, mid, "image_" + str(status))
            self.trace("free_ai", cid, mid, modality="image", result=status, local_protection="continues")
            return
        self.free_ai_success(cid, mid, "image", status, flags)
        if not flags or not self.current_proof(cid, mid, sample, generation) or time.monotonic() - received > 90:
            return
        state = self.state() or {}
        current = state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base), {})
        if current.get("decision") or current.get("cancelled"):
            return
        # Recheck a human safe decision after API I/O; a changed generation
        # invalidates the source. Image-only detections never teach auto rules.
        latest = self.knowledge()
        if (latest.get("auto_archive_overrides", {}).get(archive_key, {}).get("safe")
                or auto_knowledge_match(sample, profile, latest, correction_only=True)
                or adaptive.positive_match(sample, profile, latest.get("entries", {}))):
            return
        overlay = semantic_analysis.free_visual_overlay(flags, text, profile, latest.get("reference_enabled", {}))
        if not overlay:
            return
        level, category, reason = overlay
        if unresolved_archive and level == "confirmed":
            level, reason = "suspect", "free_ai_visual_archive_review"
        self.trace("free_ai", cid, mid, modality="image", result=level, category=category, reason=reason)
        if current.get("review_level") in ("suspect", "confirmed") and level == "suspect":
            current["free_ai_review"] = {"reason": reason, "category": category,
                "scores": {key: score for key, score in flags.items() if not key.startswith("_")}}
            await self.persist(bot, wait_remote=False)
            if any(isinstance(v, (int, float)) and not isinstance(v, bool) and v > .80 for v in current["free_ai_review"]["scores"].values()):
                self.event(cid, uid, mid, Verdict("suspect", reason), "review_only", persist=False)
            return
        sample = {**sample, "free_ai_reason": reason, "free_ai_category": category,
                  "free_ai_scores": {key: score for key, score in flags.items() if not key.startswith("_")}}
        verdict = Verdict(level, reason, adaptive.context_model_key(category) if level == "confirmed" else "")
        await self._apply_classified(bot, cid, uid, mid, sample, generation, verdict, time.perf_counter())

    async def drain_free_ai(self, bot):
        async def work(item):
            cid, uid, mid, sample, generation, received, baseline = item
            try:
                if not self.current_proof(cid, mid, sample, generation) or time.monotonic() - received > 90:
                    return
                state = self.state() or {}
                base = self.incident_id(cid, mid)
                current = state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base), {})
                if current.get("decision"):
                    return
                text = sample.get("analysis_text") or sample.get("text", "")
                status, flags = await self.free_ai.scan(text)
                if status not in ("ok", "cached"):
                    if status != "skipped":
                        self.free_ai_diagnostic(cid, mid, status)
                    return
                self.free_ai_success(cid, mid, "text", status, flags)
                if not flags or not self.current_proof(cid, mid, sample, generation) or time.monotonic() - received > 90:
                    return
                state = self.state() or {}
                current = state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base), {})
                if current.get("decision"):
                    return
                knowledge = self.knowledge()
                overlay = semantic_analysis.free_moderation_overlay(
                    flags, text, adaptive.features(text), knowledge.get("reference_enabled", {}))
                if not overlay:
                    return
                level, category, reason = overlay
                self.trace("free_ai", cid, mid, result=level, category=category, reason=reason)
                # Do not issue a duplicate review notice if already pending.
                if current.get("review_level") in ("suspect", "confirmed") and level == "suspect":
                    current["free_ai_review"] = {"reason": reason, "category": category,
                        "scores": {key: score for key, score in flags.items() if not key.startswith("_")}}
                    await self.persist(bot, wait_remote=False)
                    return
                # Apply only to the current exact message revision. Existing
                # authorization, mode and action guards still govern execution.
                sample["free_ai_category"] = category
                sample["free_ai_reason"] = reason
                sample["free_ai_scores"] = {key: score for key, score in flags.items() if not key.startswith("_")}
                verdict = Verdict(level, reason, adaptive.context_model_key(category) if level == "confirmed" else "")
                await self._apply_classified(bot, cid, uid, mid, sample, generation, verdict, time.perf_counter())
            except Exception as exc:
                self.free_ai_diagnostic(cid, mid, type(exc).__name__)
            finally:
                self.free_ai_queue.task_done()

        while not self.free_ai_queue.empty():
            batch = [self.free_ai_queue.get_nowait()[2] for _ in range(min(4, self.free_ai_queue.qsize()))]
            await asyncio.gather(*(work(item) for item in batch))
            await asyncio.sleep(0)

    async def _apply_classified(self, bot, cid, uid, mid, sample, generation, verdict, started):
        if not self.current_proof(cid, mid, sample, generation):
            self.trace("analysis_skip", cid, mid, reason="classified_source_changed_or_missing")
            return
        if verdict.learning_id:
            current = self.cached_auto_entry(verdict.learning_id)
            if current.get("enabled") is not True or current.get("corrected_safe") is True:
                return
        behavior = sample.get("behavioral_policy")
        self.trace(
            "classification",
            cid,
            mid,
            level=verdict.level,
            reason=verdict.reason or "no_actionable_context",
            context_messages=len(sample.get("context_evidence", ())),
        )
        if sample.get("sender_kind") == "bot" and uid == (await bot.get_me()).id:
            return
        member = None
        member_lookup_error = None
        if sample.get("sender_kind") != "channel":
            permission_started = time.perf_counter()
            try:
                member = await bot.get_chat_member(cid, uid)
            except Exception as exc:
                member_lookup_error = api_failure(exc)
                self.trace(
                    "permissions_unavailable",
                    cid,
                    mid,
                    source="get_chat_member_target",
                    reason=member_lookup_error,
                    decision="continue_classification_only",
                )
            finally:
                self.measurements.add(
                    "member_lookup",
                    (time.perf_counter() - permission_started) * 1000,
                )
            if self._r2_exempt(uid):
                self.trace("decision_skip", cid, mid, reason="protected_or_nonmember_sender")
                return
        if not self.current_proof(cid, mid, sample, generation):
            return
        state = self.state() or {}
        base = self.incident_id(cid, mid)
        current = state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base), {})
        if (current.get("decision") or current.get("context_resolution_saved")) and current.get("proof") == sample["source_fingerprint"]:
            self.trace("decision_skip", cid, mid, reason="already_decided_or_context_resolved")
            return
        incident = self.incident(cid, uid, mid, sample, kind="automatic")
        if sample.get("rule_snapshot"):
            incident["rule_snapshot"] = sample["rule_snapshot"]
        if sample.get("free_ai_reason"):
            incident["free_ai_review"] = {"reason": sample["free_ai_reason"], "category": sample["free_ai_category"],
                "scores": sample.get("free_ai_scores", {})}
        if behavior:
            incident["behavioral_policy"] = copy.deepcopy(behavior)
        if member_lookup_error:
            incident["target_member_lookup_error"] = member_lookup_error
        incident["category"] = sample.get("free_ai_category") or (
            verdict.reason if verdict.reason in adaptive.CATEGORIES else
            next((category for category in adaptive.CATEGORIES
                  if verdict.model == adaptive.context_model_key(category) and verdict.model),
                 "unsolicited")
        )
        incident["review_reason"] = verdict.reason
        if verdict.learning_id:
            incident["knowledge_id"] = verdict.learning_id
        if verdict.human_entry_id:
            incident["human_knowledge_id"] = verdict.human_entry_id
        if member_lookup_error and incident.get("kind") == "automatic" and verdict.level != "confirmed":
            # Unknown member status must never trigger automatic punishment;
            # keep the incident visible for human review. Manual, authorized
            # decisions can still delete the exact reported message safely.
            verdict = Verdict("suspect", "member_status_unavailable")
            incident["review_reason"] = verdict.reason
        incident.setdefault("timing_ms", {})["processing"] = (
            time.perf_counter() - started
        ) * 1000
        if incident.get("decision"):
            return
        review_level_changed = incident.get("review_level") != verdict.level
        incident["review_level"] = verdict.level
        if verdict.level != "confirmed" or self.mode(cid) == "MONITOR":
            changed = self.event(
                cid, uid, mid, verdict, "review_only", notify=False, persist=False
            )
            if not changed:
                if not review_level_changed and incident.get("evidence_saved") is not False and not sample.get("free_ai_scores"):
                    return
            incident["evidence_saved"] = True
            if not await self.persist(bot, wait_remote=False):
                incident["evidence_saved"] = False
                return
            # The evidence and incident now exist in the local journal. Only
            # then expose the event to a notification worker.
            scores = sample.get("free_ai_scores", {})
            strong = any(isinstance(v, (int, float)) and not isinstance(v, bool) and v > .80 for v in scores.values())
            profile = adaptive.features(sample.get("analysis_text") or sample.get("text", ""))
            risk_review = (incident.get("category") in ("medical", "financial", "sexual")
                           and not profile.get("protected")
                           and bool(set(profile.get("signals", ())) & {"contact", "link", "request"}))
            self.event(cid, uid, mid, verdict, "review_only", notify=strong or risk_review or verdict.level == "confirmed", persist=False)
            self.queue_review_refresh(bot, incident)
        else:
            await self.decide(bot, incident, "violation", 0, verdict=verdict)
            if behavior and incident.get("results", {}).get("restrict") is True:
                await self._cleanup_behavior_related(bot, incident, behavior)
        self.measurements.add("processing", (time.perf_counter() - started) * 1000)

    async def human_entry_authorized(self, bot, incident, verdict):
        if not verdict.human_entry_id:
            return False
        sample = self.incident_sample(incident)
        if not sample:
            return False
        # Recovery can move active knowledge to a verified archive between
        # classification and execution. Resolve the actual current record.
        state = self.state() or {}
        key = verdict.human_entry_id
        entry = self.knowledge().get("entries", {}).get(key)
        if entry is None:
            entry = await self.records.knowledge_record(bot, "entries", key)
        state = self.state() or {}
        entry = self.knowledge().get("entries", {}).get(key) or entry
        entry = {**(entry or {}), **state.get("record_overrides", {}).get(f"entries:{key}", {})}
        if not human_entry_matches(entry, sample):
            return False
        linked = entry.get("model")
        if linked:
            model = state.get("models", {}).get(linked)
            if model is None:
                model = await self.records.knowledge_record(bot, "models", linked)
            state = self.state() or {}
            model = state.get("models", {}).get(linked) or model
            model = {**(model or {}), **state.get("record_overrides", {}).get(f"models:{linked}", {})}
            if not model or model.get("enabled") is not True or model.get("blocked_learning"):
                return False
        profile = adaptive.features(sample.get("analysis_text") or sample.get("text", ""))
        knowledge = self.knowledge()
        if auto_knowledge_match(sample, profile, knowledge, correction_only=True):
            return False
        return not adaptive.positive_match(sample, profile, knowledge.get("entries", {}))

    async def verify_restriction(self, bot, incident, generation):
        """Readback only: an uncertain or accepted request must not be resubmitted."""
        confirmed = None
        for attempt in range(2):
            if attempt:
                await asyncio.sleep(0.25)
            if not self.execution_enabled(incident, generation):
                return None
            try:
                observed = await bot.get_chat_member(incident["chat_id"], incident["user_id"])
            except Exception as exc:
                incident["restriction_diagnostic"] = api_diagnostic(exc)
                incident["restriction_failure"] = "post_restriction_verification_failed: " + api_failure(exc)
                continue
            if not self.execution_enabled(incident, generation):
                return None
            until = getattr(observed, "until_date", 0)
            until = until.timestamp() if hasattr(until, "timestamp") else until
            confirmed = (observed.status == "restricted" and not until
                         and all(getattr(observed, name, None) is False for name in PERMISSIONS))
            if confirmed:
                incident.pop("restriction_failure", None)
                incident.pop("restriction_diagnostic", None)
                return True
            incident["restriction_failure"] = "telegram_did_not_confirm_all_send_permissions_disabled"
        return confirmed

    async def enforce_incident(self, bot, incident, verdict, generation):
        cid, uid, mid = incident["chat_id"], incident["user_id"], incident["message_id"]
        results = incident.setdefault("results", {})
        moderator_review = incident.get("manual_authorized") is True and bool(incident.get("actor_id"))
        incident["review_retryable"] = False
        uncertain = incident.setdefault("uncertain_operations", {})
        pending = incident.get("pending_operation")
        if pending in ("delete", "command", "restrict") and results.get(pending) is None:
            uncertain[pending] = True
        context_results = incident.setdefault("context_delete_results", {})
        if incident.get("context_pending") is not None:
            uncertain[f"context:{incident['context_pending']}"] = True
        origin = incident.get("source")
        if not origin or origin.get("generation") != self.generation:
            incident["status"] = "stale_source_no_action"
            return
        # Serialize only the same chat+target pair.  Telegram I/O for one
        # violation must never freeze enforcement in unrelated groups.
        target_key = f"{cid}:{uid or mid}"
        target_lock = self.enforcement_locks.setdefault(target_key, asyncio.Lock())
        self.enforcement_locks.move_to_end(target_key)
        if len(self.enforcement_locks) > 2048:
            for old_key, old_lock in list(self.enforcement_locks.items()):
                if old_key != target_key and not old_lock.locked():
                    self.enforcement_locks.pop(old_key, None)
                    if len(self.enforcement_locks) <= 1536:
                        break
        async with target_lock:
            if not self.execution_enabled(incident, generation):
                incident["status"] = ("context_evidence_changed" if incident.get("context_evidence")
                                      and not self.context_sources_valid(cid, uid, incident["context_evidence"], generation,
                                                                         parent_id=incident["id"])
                                      else "mode_changed_or_stopped")
                return
            current_source = self.sources.get(f"{cid}:{mid}")
            if not current_source or current_source["proof"] != incident["proof"]:
                incident["status"] = "source_changed_no_action"
                return

            # Read the target status only to protect privileged accounts and to
            # decide whether restriction can be safely owned. A failed lookup
            # must not block deletion of this exact, authorized incident.
            # Never use membership from an earlier execution attempt.
            for field in ("target_member_status", "target_member_checked_at", "target_member_lookup_error", "target_member_lookup_diagnostic"):
                incident.pop(field, None)
            member = None
            restriction_reason = "sender_identity_unavailable" if (
                not uid or incident.get("sender_kind") == "channel"
            ) else None
            if uid and incident.get("sender_kind") != "channel":
                try:
                    member = await bot.get_chat_member(cid, uid)
                except Exception as exc:
                    restriction_reason = "target_member_lookup_failed: " + api_failure(exc)
                    incident["target_member_lookup_error"] = api_failure(exc)
                    incident["target_member_lookup_diagnostic"] = api_diagnostic(exc)
                    self.trace(
                        "permissions_unavailable", cid, mid,
                        source="get_chat_member_target", reason=api_diagnostic(exc),
                        action="delete_allowed_restriction_skipped",
                    )
            if member is not None:
                # Record the actual Telegram membership state seen for this
                # specific attempt; do not guess 'left' from a failed request.
                incident["target_member_status"] = member.status
                incident["target_member_checked_at"] = time.time()
            if uid and self._r2_exempt(uid):
                incident["status"] = "protected_account_no_action"
                return
            if member and member.status in ("creator", "administrator", "owner"):
                incident["target_is_admin"] = True
                restriction_reason = "telegram_admin_requires_manual_demotion"

            async def guard():
                active = self.state()
                if verdict.learning_id:
                    learned = self.cached_auto_entry(verdict.learning_id)
                    if learned.get("enabled") is not True or learned.get("corrected_safe") is True:
                        return False
                model = (active["models"].get(verdict.model) or self.records.cached("models", verdict.model) or incident.get("rule_snapshot")) if active else None
                if model:
                    model = {**model, **active.get("record_overrides", {}).get(f"models:{verdict.model}", {})}
                behavioral = bool(incident.get("behavioral_policy"))
                builtin_context = verdict.model in {
                    adaptive.context_model_key(category)
                    for category in ("medical", "financial", "sexual", "promotion")
                }
                human_reference = await self.human_entry_authorized(bot, incident, verdict) if verdict.human_entry_id else False
                approved_review = (moderator_review and incident.get("decision") == "violation"
                                   and incident.get("decision_saved") is True and incident.get("manual_authorized") is True
                                   and incident.get("corrected_decision") != "safe")
                source = self.sources.get(f"{cid}:{mid}")
                if (
                    (
                        not behavioral
                        and not builtin_context
                        and not approved_review
                        and not human_reference
                        and (not model or not model.get("enabled") or model.get("blocked_learning"))
                    )
                    or (verdict.human_entry_id and not human_reference and not approved_review)
                    or not self.execution_enabled(incident, generation)
                    or not source or source["proof"] != incident["proof"]
                ):
                    return False
                actor = incident.get("execution_actor_id") or incident.get("actor_id")
                if actor and not await self.authorized(bot, actor, cid, group_only=True):
                    return False
                operation = incident.get("pending_operation")
                if operation != "restrict":
                    # Telegram remains the authority for delete permission; a
                    # target-member permission lookup is intentionally not a
                    # prerequisite for deleting an approved source message.
                    return True
                if not restriction_ready or not record or existing_restriction:
                    return False
                try:
                    fresh, me = await asyncio.gather(bot.get_chat_member(cid, uid), bot.get_me())
                    bot_rights = await bot.get_chat_member(cid, me.id)
                except Exception as exc:
                    incident["restriction_failure"] = "restriction_guard_failed"
                    incident["restriction_diagnostic"] = api_diagnostic(exc)
                    if api_failure(exc) in ("network_timeout", "TimedOut", "NetworkError", "TimeoutError", "ConnectionError"):
                        incident["review_retryable"] = True
                    return False
                if bot_rights.status != "administrator" or getattr(bot_rights, "can_restrict_members", False) is not True:
                    incident["restriction_failure"] = "bot_cannot_restrict_members"
                    return False
                return bool(
                    fresh.status == (
                        "restricted"
                        if record.get("previous_status") == "restricted"
                        else "member"
                    )
                    and (
                        record.get("previous_status") != "restricted"
                        or all(
                            getattr(fresh, name, None) is record["previous"].get(name)
                            for name in PERMISSIONS
                        )
                    )
                    and self.execution_enabled(incident, generation)
                )

            # Automatic confirmed messages: journal deletion before fetching
            # restriction defaults. Keep the existing guard and uncertainty rules.
            if (not incident.get("actor_id") and not incident.get("execution_actor_id")
                    and verdict.level == "confirmed" and member is not None
                    and member.status in ("member", "restricted")
                    and not incident.get("command_message_id")
                    and not incident.get("command_message_ids")
                    and results.get("delete") is not True and not uncertain.get("delete")):
                incident["pending_operation"] = "delete"
                if not await self.persist(bot, wait_remote=False):
                    incident["status"] = "checkpoint_failed"
                    return
                delete_started = time.perf_counter()
                try:
                    ok = await self.api(bot.delete_message, guard, chat_id=cid, message_id=mid)
                    results["delete"] = ok is True
                    if ok is True:
                        incident.setdefault("confirmed_action_at", {}).setdefault("delete", time.time())
                except Exception as exc:
                    absent = exc.__class__.__name__ == "BadRequest" and "message to delete not found" in str(exc).lower()
                    rejected = exc.__class__.__name__ in ("Forbidden", "BadRequest", "RetryAfter")
                    results["delete"] = True if absent else False if rejected else None
                    if absent:
                        incident["delete_confirmed_absent"] = True
                        incident["delete_outcome_source"] = "telegram_message_already_absent"
                    elif not rejected:
                        uncertain["delete"] = True
                    incident["failure_reason"] = api_failure(exc)
                elapsed = round((time.perf_counter() - delete_started)*1000, 1)
                self.trace("action", cid, mid, operation="delete", result="confirmed" if results.get("delete") is True else "not_confirmed", duration_ms=elapsed, path="early_delete")
                incident.setdefault("timing_ms", {})["delete"] = elapsed
                incident.pop("pending_operation", None)
                if not await self.persist(bot, wait_remote=False):
                    incident["status"] = "checkpoint_failed"
                    return
                if results.get("delete") is not True:
                    incident["status"] = "action_uncertain" if uncertain.get("delete") else "action_incomplete"
                    return

            preparation_started = time.perf_counter()
            state = self.state()
            key = f"{cid}:{uid}" if uid else None
            stored_record = state["restrictions"].get(key) if key else None
            record = None
            own_restriction = False
            restriction_ready = False
            existing_restriction = False
            if not uid or incident.get("sender_kind") == "channel":
                restriction_ready = False
            elif member and member.status == "restricted":
                until = getattr(member, "until_date", 0)
                until = until.timestamp() if hasattr(until, "timestamp") else until
                current_permissions = {
                    name: getattr(member, name, None) for name in PERMISSIONS
                }
                permissions_complete = all(
                    type(value) is bool for value in current_permissions.values()
                )
                fully_restricted = (
                    permissions_complete
                    and all(value is False for value in current_permissions.values())
                    and not until
                )
                own_restriction = bool(
                    stored_record
                    and stored_record.get("restriction_confirmed") is True
                    and not stored_record.get("external_change")
                    and fully_restricted
                )
                if fully_restricted:
                    incident.pop("restriction_failure", None)
                    incident.pop("restriction_diagnostic", None)
                    uncertain.pop("restrict", None)
                    # A restricted status alone is not proof: Telegram can
                    # retain send rights on a partially restricted member.
                    record = stored_record if own_restriction else None
                    restriction_ready = True
                    existing_restriction = True
                    results["restrict"] = True
                    if stored_record and not stored_record.get("external_change"):
                        record = stored_record
                        record["restriction_confirmed"] = True
                        record["status"] = "restricted"
                elif incident.get("restriction_request_accepted") or uncertain.get("restrict"):
                    restriction_reason = "prior_restriction_unconfirmed_readback_only"
                else:
                    # Upgrade a partial/temporary restriction only from a
                    # complete Telegram permission snapshot, retaining that
                    # exact snapshot for the administrator's restore action.
                    if not permissions_complete:
                        restriction_reason = "restricted_member_permissions_incomplete"
                    else:
                        chat = None
                        bot_rights = None
                        try:
                            chat, me = await asyncio.gather(bot.get_chat(cid), bot.get_me())
                            bot_rights = await bot.get_chat_member(cid, me.id)
                        except Exception as exc:
                            restriction_reason = "restricted_member_guard_failed: " + api_failure(exc)
                            incident["restriction_diagnostic"] = api_diagnostic(exc)
                        defaults = getattr(chat, "permissions", None) if chat else None
                        defaults_complete = defaults is not None and all(
                            type(getattr(defaults, name, None)) is bool
                            for name in PERMISSIONS
                        )
                        if chat and getattr(chat, "type", None) != "supergroup":
                            restriction_reason = "restriction_requires_supergroup"
                        elif not defaults_complete:
                            restriction_reason = restriction_reason or "default_chat_permissions_missing_or_incomplete"
                        elif not (
                            bot_rights
                            and bot_rights.status == "administrator"
                            and getattr(bot_rights, "can_restrict_members", False) is True
                        ):
                            restriction_reason = "bot_cannot_restrict_members"
                        else:
                            reusing_owned_snapshot = bool(
                                stored_record
                                and stored_record.get("external_change") is not True
                                and isinstance(stored_record.get("previous"), dict)
                                and all(
                                    type(stored_record["previous"].get(name)) is bool
                                    for name in PERMISSIONS
                                )
                            )
                            if reusing_owned_snapshot:
                                record = stored_record
                            else:
                                if stored_record:
                                    history = state.setdefault("restriction_history", [])
                                    history.append(copy.deepcopy(stored_record))
                                    del history[:-500]
                                record = {
                                    "chat_id": cid,
                                    "user_id": uid,
                                    "message_id": mid,
                                    "previous": dict(current_permissions),
                                    "previous_api_values": dict(current_permissions),
                                    "previous_source": "getChatMember.restricted_permissions",
                                    "previous_until": int(until or 0),
                                    "previous_status": "restricted",
                                    "status": "pending",
                                    "reason": verdict.reason,
                                    "model": verdict.model,
                                    "at": time.time(),
                                    "incident_id": incident["id"],
                                    "actor_id": incident.get("actor_id", 0),
                                    "restriction_confirmed": False,
                                }
                                state["restrictions"][key] = record
                            record.update(
                                message_id=mid,
                                incident_id=incident["id"],
                                status="pending",
                                restriction_confirmed=False,
                            )
                            restriction_ready = True
            elif member and member.status == "member" and (incident.get("restriction_request_accepted") or uncertain.get("restrict")):
                restriction_reason = "prior_restriction_unconfirmed_readback_only"
            elif member and member.status == "member":
                chat = None
                try:
                    chat = await bot.get_chat(cid)
                except Exception as exc:
                    restriction_reason = "get_chat_failed: " + api_failure(exc)
                    incident["restriction_diagnostic"] = api_diagnostic(exc)
                    self.trace(
                        "permissions_unavailable", cid, mid,
                        source="get_chat", reason=api_diagnostic(exc),
                        action="delete_allowed_restriction_skipped",
                    )
                if chat and getattr(chat, "type", None) != "supergroup":
                    restriction_reason = "restriction_requires_supergroup"
                defaults = getattr(chat, "permissions", None) if chat else None
                raw_previous = (
                    {name: getattr(defaults, name, None) for name in PERMISSIONS}
                    if defaults is not None else None
                )
                if raw_previous is None or any(type(value) is not bool for value in raw_previous.values()):
                    restriction_reason = restriction_reason or "default_chat_permissions_missing_or_incomplete"
                else:
                    try:
                        me = await bot.get_me()
                        bot_rights = await bot.get_chat_member(cid, me.id)
                    except Exception as exc:
                        restriction_reason = "bot_rights_lookup_failed: " + api_failure(exc)
                        incident["restriction_diagnostic"] = api_diagnostic(exc)
                        self.trace(
                            "permissions_unavailable", cid, mid,
                            source="get_chat_member_bot", reason=api_diagnostic(exc),
                            action="delete_allowed_restriction_skipped",
                        )
                    else:
                        incident["bot_can_delete_messages"] = getattr(
                            bot_rights, "can_delete_messages", None
                        )
                        if not (
                            bot_rights.status == "administrator"
                            and getattr(bot_rights, "can_restrict_members", False) is True
                        ):
                            restriction_reason = "bot_cannot_restrict_members"
                        else:
                            prior = state.setdefault("restriction_history", [])
                            if stored_record and stored_record.get("status") in ("restored", "externally_changed"):
                                prior.append(copy.deepcopy(stored_record))
                            record = {
                                "chat_id": cid,
                                "user_id": uid,
                                "message_id": mid,
                                "previous": dict(raw_previous),
                                "previous_api_values": dict(raw_previous),
                                "previous_source": "getChatFullInfo.permissions",
                                "previous_until": 0,
                                "previous_status": "member",
                                "status": "pending",
                                "reason": verdict.reason,
                                "model": verdict.model,
                                "at": time.time(),
                                "incident_id": incident["id"],
                                "actor_id": incident.get("actor_id", 0),
                                "restriction_confirmed": False,
                            }
                            state["restrictions"][key] = record
                            restriction_ready = True
            else:
                restriction_reason = restriction_reason or (
                    "target_status_unavailable" if member is None
                    else "target_not_restrictable_status:" + str(member.status)
                )

            if (incident.get("restriction_request_accepted") or uncertain.get("restrict")) and not existing_restriction:
                restriction_ready = False
                restriction_reason = "prior_restriction_unconfirmed_readback_only"
            if not restriction_ready:
                # None means not completed; an explicit /x retry may re-read
                # current API state later. No fabricated permission record is made.
                results["restrict"] = None
                incident["restriction_failure"] = restriction_reason or "previous_permissions_unavailable"
                if restriction_reason and ("lookup_failed" in restriction_reason or "get_chat_failed" in restriction_reason):
                    incident["review_retryable"] = True
                self.trace(
                    "permissions_unavailable", cid, mid,
                    source="prior_permission_snapshot", reason=incident["restriction_failure"],
                    action="delete_allowed_restriction_skipped",
                )
            if not await self.persist(bot, wait_remote=False):
                incident["status"] = "checkpoint_failed"
                return

            self.trace("action_preparation", cid, mid, duration_ms=round((time.perf_counter()-preparation_started)*1000, 1))
            ChatPermissions = self.h.get("ChatPermissions", _TelegramChatPermissions)

            operations = (
                ["delete", "command", "restrict"]
                if incident.get("command_message_id") or incident.get("command_message_ids")
                else ["delete", "restrict"]
            )
            for operation in operations:
                if operation == "restrict" and not restriction_ready:
                    continue
                if (
                    operation == "delete"
                    and incident.get("bot_can_delete_messages") is False
                ):
                    results[operation] = False
                    incident["status"] = "missing_bot_rights"
                    self.trace(
                        "action", cid, mid, operation=operation,
                        result="skipped", reason="bot_delete_permission_false",
                    )
                    break
                if results.get(operation) is True:
                    continue
                if operation in ("delete", "command") and uncertain.get(operation):
                    # Bot API has no getMessage read to reconcile a timed-out
                    # deletion. Do not repeat an operation with an unknown result.
                    incident["status"] = "action_uncertain"
                    continue
                incident["pending_operation"] = operation
                if not await self.persist(bot, wait_remote=False):
                    incident["status"] = "checkpoint_failed"
                    incident.pop("pending_operation", None)
                    return
                started = time.perf_counter()
                review_diagnostic = {}
                try:
                    if operation == "restrict":
                        ok = await self.api(
                            bot.restrict_chat_member, guard, _review_diagnostic=review_diagnostic,
                            chat_id=cid, user_id=uid,
                            permissions=ChatPermissions(**dict.fromkeys(PERMISSIONS, False)),
                            use_independent_chat_permissions=True, until_date=0,
                        )
                        if ok is True:
                            incident["restriction_request_accepted"] = True
                            # Journal the accepted request before readback; never resend it blindly.
                            await self.persist(bot, wait_remote=False)
                            ok = await self.verify_restriction(bot, incident, generation)
                    elif operation == "delete":
                        ok = await self.api(bot.delete_message, guard, _review_diagnostic=review_diagnostic,
                                            chat_id=cid, message_id=mid)
                    else:
                        command_ids = incident.get("command_message_ids") or [incident["command_message_id"]]
                        deleted_ids = set(incident.get("command_deleted_ids", []))
                        for command_mid in command_ids:
                            if command_mid in deleted_ids:
                                continue
                            try:
                                command_ok = await self.api(
                                    bot.delete_message, guard, _review_diagnostic=review_diagnostic,
                                    chat_id=cid, message_id=command_mid,
                                )
                            except Exception as exc:
                                if exc.__class__.__name__ == "BadRequest" and "message to delete not found" in str(exc).lower():
                                    command_ok = True
                                else:
                                    raise
                            if command_ok is not True:
                                ok = False
                                break
                            deleted_ids.add(command_mid)
                            incident["command_deleted_ids"] = sorted(deleted_ids)
                            if not await self.persist(bot, wait_remote=False):
                                ok = False
                                break
                        else:
                            ok = True
                    results[operation] = None if ok is None else ok is True
                    if review_diagnostic and ok is not True:
                        incident["failure_reason"] = review_diagnostic["reason"]
                        if review_diagnostic["reason"] == "telegram_rate_limited":
                            incident["review_retryable"] = True
                    if operation == "restrict":
                        if ok is True:
                            incident.pop("restriction_failure", None)
                            incident.pop("restriction_diagnostic", None)
                        else:
                            incident.setdefault("restriction_failure", review_diagnostic.get("reason", "restriction_unconfirmed"))
                    if ok is True and operation in ("delete", "restrict"):
                        uncertain.pop(operation, None)
                        incident.setdefault("confirmed_action_at", {}).setdefault(operation, time.time())
                    self.trace(
                        "action", cid, mid, operation=operation,
                        result="confirmed" if ok else "not_confirmed",
                        duration_ms=round((time.perf_counter() - started) * 1000, 1),
                        reason=(incident.get("restriction_failure") if operation == "restrict" else review_diagnostic.get("reason")) if not ok else None,
                    )
                    if operation == "restrict" and ok and record:
                        record["restriction_confirmed"] = True
                        record["status"] = "restricted"
                    if not ok:
                        incident["status"] = "action_incomplete"
                        if operation != "delete" or incident.get("command_message_id"):
                            break
                except Exception as exc:
                    if operation in ("delete", "command") and exc.__class__.__name__ == "BadRequest" and "message to delete not found" in str(exc).lower():
                        results[operation] = True
                        if operation == "delete":
                            incident["delete_confirmed_absent"] = True
                            incident["delete_outcome_source"] = "telegram_message_already_absent"
                        continue
                    rejected = exc.__class__.__name__ in ("Forbidden", "BadRequest", "RetryAfter")
                    results[operation] = False if rejected else None
                    if not rejected:
                        uncertain[operation] = True
                        if operation != "restrict" and api_failure(exc) in ("network_timeout", "TimedOut", "NetworkError", "TimeoutError", "ConnectionError"):
                            incident["review_retryable"] = True
                    incident["status"] = "action_incomplete" if rejected else "action_uncertain"
                    incident["failure_reason"] = api_failure(exc)
                    incident["failure_diagnostic"] = api_diagnostic(exc)
                    if operation == "restrict":
                        incident["restriction_failure"] = api_failure(exc)
                        if not rejected and await self.verify_restriction(bot, incident, generation) is True:
                            results[operation] = True
                            uncertain.pop(operation, None)
                            incident.setdefault("confirmed_action_at", {}).setdefault(operation, time.time())
                            if record:
                                record["restriction_confirmed"] = True
                            self.trace("action", cid, mid, operation=operation, result="confirmed", path="readback")
                            continue
                    self.trace(
                        "action", cid, mid, operation=operation,
                        result="failed", reason=api_diagnostic(exc),
                    )
                    if operation != "delete" or incident.get("command_message_id"):
                        break
                finally:
                    duration = (time.perf_counter() - started) * 1000
                    self.measurements.add(operation, duration)
                    incident.setdefault("timing_ms", {})[operation] = duration
                    await self.persist(bot, wait_remote=False)

            if results.get("delete") is True and results.get("restrict") is True:
                uncertain.pop("restrict", None)
                for piece in incident.get("context_evidence", ()):
                    previous_mid = piece["message_id"]
                    key = str(previous_mid)
                    if previous_mid == mid or context_results.get(key) is True or uncertain.get(f"context:{previous_mid}"):
                        continue
                    incident["pending_operation"] = "delete_context"
                    incident["context_pending"] = previous_mid
                    if not await self.persist(bot, wait_remote=False):
                        incident.pop("context_pending", None)
                        incident["status"] = "checkpoint_failed"
                        return
                    try:
                        context_diagnostic = {} if moderator_review else None
                        context_results[key] = await self.api(bot.delete_message, guard, _review_diagnostic=context_diagnostic,
                                                              chat_id=cid, message_id=previous_mid)
                        if context_diagnostic and context_results[key] is not True:
                            incident["failure_reason"] = context_diagnostic["reason"]
                            incident["review_retryable"] = context_diagnostic["reason"] == "telegram_rate_limited"
                    except Exception as exc:
                        absent = exc.__class__.__name__ == "BadRequest" and "message to delete not found" in str(exc).lower()
                        rejected = exc.__class__.__name__ in ("Forbidden", "BadRequest", "RetryAfter")
                        context_results[key] = True if absent else False if rejected else None
                        if not absent and not rejected:
                            uncertain[f"context:{previous_mid}"] = True
                        incident["failure_reason"] = api_failure(exc)
                    finally:
                        incident.pop("context_pending", None)
                        self.trace("action", cid, previous_mid, operation="delete_context", context_of=mid,
                                   result="confirmed" if context_results.get(key) is True else "not_confirmed")
                        await self.persist(bot, wait_remote=False)

            if results.get("delete") is True and results.get("restrict") is True:
                incident["status"] = (
                    "action_incomplete"
                    if (incident.get("command_message_id") and not results.get("command"))
                    or any(value is not True for value in context_results.values())
                    else "deleted_existing_restriction"
                    if existing_restriction
                    else "restricted_deleted"
                )
            elif results.get("delete") is True and results.get("restrict") is not True:
                if incident.get("status") != "action_uncertain":
                    incident["status"] = "deleted_restriction_unavailable"
            elif results.get("delete") is None:
                incident["status"] = "action_uncertain"

            if record:
                record["status"] = (
                    "restricted_deleted" if results.get("restrict") and results.get("delete")
                    else "restricted_delete_unconfirmed" if results.get("restrict")
                    else "action_uncertain" if results.get("restrict") is None
                    else "not_confirmed"
                )
            incident.pop("pending_operation", None)
            incident["executed_at"] = time.time()
            incident["existing_restriction"] = existing_restriction
            self.event(
                cid, uid, mid, verdict, incident["status"],
                notify=not incident.get("actor_id") and incident["status"] not in (
                    "restricted_deleted", "deleted_existing_restriction",
                ),
            )
            await self.persist(bot, wait_remote=False)

    async def restore(self, bot, actor, cid, uid, *, appeal_ticket=None):
        ChatPermissions = self.h.get("ChatPermissions", _TelegramChatPermissions)

        async def permitted():
            if appeal_ticket is not None:
                parent = (self.state() or {}).get("incidents", {}).get(appeal_ticket.get("incident_id"), {})
                record = (self.state() or {}).get("restrictions", {}).get(f"{cid}:{uid}", {})
                return (self.appeal_authorized(actor, parent, appeal_ticket)
                        and parent.get("chat_id") == cid and parent.get("user_id") == uid
                        and record.get("incident_id") == parent.get("id"))
            return await self.authorized(bot, actor, cid) or await self.central(bot, actor)

        if not await permitted():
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
                permissions = {
                    key: getattr(defaults, key, None) is True for key in PERMISSIONS
                }
                until = 0
            else:
                # Never exceed the group's current default rights.
                permissions = {
                    key: bool(value and getattr(defaults, key, None) is True)
                    for key, value in permissions.items()
                }
            if any(type(value) is not bool for value in permissions.values()):
                return False

            async def guard():
                if not await permitted():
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
        allowed = await self.scoped_groups(context.bot, uid)
        owner = self.h["_is_bot_owner"](uid)
        if owner:
            allowed = [
                cid
                for cid, chat in self.h["known_chats"].items()
                if chat.get("type") in ("group", "supergroup")
            ]
        if not allowed and not owner:
            await self.console.open(update, context)
            return
        sent = await context.bot.send_message(
            chat_id=uid,
            text="إدارة حماية المحتوى",
            reply_markup=await self.navigation(context.bot, uid),
        )
        self.h.setdefault("_ACTIVE_ADMIN_UI", {})[uid] = (uid, sent.message_id)

    def root_keyboard(self, allowed, page=0, owner=False, settings_owner=True):
        rows = [
            [("إدارة حماية المجموعات", "protect:groups:0")],
            [("مراجعة المحتوى", "protect:cases:p:0:0")],
            [("المخالفات المعالجة", "protect:cases:h:0:0")],
            [("الحسابات المقيدة ورفع القيود", "protect:restricted:0")],
            [("تقارير الحماية", "protect:reporthub")],
            [("إعدادات الحماية المركزية", "protect:settingshub")],
        ]
        if not owner:
            rows = [rows[index] for index in (0, 2, 3, 4)]
        elif not settings_owner:
            rows = [row for row in rows if row[0][1] != "protect:settingshub"]
        return self.markup(rows + [[("✖️ إغلاق القائمة", "protect:close_ui")]])

    async def scoped_groups(self, bot, uid):
        return sorted(await self.console.allowed(bot, uid, "details") | await self.console.allowed(bot, uid, "execute")
                      | await self.pending_scope(bot, uid, "decide"))

    async def pending_scope(self, bot, uid, capability="decide"):
        """Expose existing decision/execution grants, retaining live role checks."""
        scope = set(await self.console.central_scope(bot, uid))
        for cid in await self.console.allowed(bot, uid, capability) - scope:
            if await self.authorized(bot, uid, cid, group_only=True, capability=capability):
                scope.add(cid)
        return scope

    async def navigation(self, bot, uid):
        if self.h["_is_bot_owner"](uid):
            return self.root_keyboard(await self.scoped_groups(bot, uid), owner=True,
                                      settings_owner=self.h["_is_bot_owner"](uid))
        rows = []
        if await self.pending_scope(bot, uid, "decide") or await self.pending_scope(bot, uid, "execute"):
            rows.append([("مراجعة واعتماد المخالفات", "protect:cases:p:0:0")])
        if await self.console.allowed(bot, uid, "details"):
            rows.append([("التقرير الأمني PDF", "protect:export")])
        if self.h.get("_support_allowed", lambda _: False)(uid):
            rows.append([("الدعم التقني", "oks:staff")])
        return self.markup(rows + [[("✖️ إغلاق القائمة", "protect:close_ui")]])

    # Historical incidents have persisted moderator verdicts, but their original
    # Telegram messages are not present in this runtime's trusted source cache.
    # An old proof hash cannot authorize a destructive Telegram operation.
    HISTORICAL_UNEXECUTABLE = frozenset((
        "source_changed_no_action", "stale_source_no_action",
        "source_capture_required", "cancelled_no_action",
        "previous_permissions_unavailable", "context_evidence_changed",
    ))

    def historical_eligible(self, item, uid, *, legacy_gap=False):
        if item.get("cancelled") or item.get("context_resolved_by") or item.get("pending_operation") or item.get("status") in ("processing", "action_uncertain"):
            return False
        if item.get("corrected_decision"):
            return False
        # Old archive rows may predate stored proof/current pending semantics.
        # They are eligible only for a non-punitive administrative disposition;
        # this never fabricates Telegram delete/restrict results.
        if departed_case_closed(item):
            return False
        if legacy_gap:
            closure=item.get("administrative_closure") or {}
            return not (closure.get("phase") == "committed" and closure.get("remote_confirmed") is True)
        return bool(item.get("proof") and incident_pending(item))

    def historical_source_missing(self, item):
        source = self.sources.get(f"{item['chat_id']}:{item['message_id']}") or {}
        return (source.get("proof") != item.get("proof") or
                (item.get("source") or {}).get("generation") != self.generation)

    @staticmethod
    def case_visual_required(item, sample):
        attachments = sample.get("attachments") or []
        return bool(item.get("review_photo_id") or any(not str(a).startswith("contact:") for a in attachments)
                    or (attachments and not sample.get("text") and not sample.get("analysis_text")))

    def review_action_plan(self, item, uid):
        historical = self.historical_source_missing(item) or bool(item.get("target_is_admin"))
        prior = item.get("decision")
        closure = item.get("administrative_closure") or {}
        capability = "decide" if historical or not prior else "execute"
        actions, reason = [], ""
        if (not item.get("proof") or item.get("corrected_decision") or item.get("context_resolved_by")
                or not incident_pending(item)):
            reason = "case_resolved_or_missing_proof"
        elif historical and not self.historical_eligible(item, uid):
            reason = "historical_not_eligible"
        elif not historical and self.mode(item["chat_id"]) == "OFF":
            reason = "protection_off"
        elif not historical and (item.get("status") in self.HISTORICAL_UNEXECUTABLE or item.get("pending_operation")
                                 or item.get("status") in ("processing", "action_uncertain", "protected_account_no_action")
                                 or any((item.get("uncertain_operations") or {}).values())):
            reason = "execution_not_currently_eligible"
        else:
            actions = ["safe", "violation"] if not prior else ["violation"] if prior == "violation" else []
            if historical and closure.get("phase") == "checkpoint_pending" and closure.get("proof") == item.get("proof"):
                actions = [a for a in actions if a == closure.get("verdict")]
            if not actions:
                reason = "decision_not_eligible"
        return {"historical":historical, "prior":prior, "capability":capability, "actions":actions, "reason":reason}

    def review_action_buttons(self, item, uid=0):
        plan = self.review_action_plan(item, uid)
        iid, token = item["id"], item["proof"][:10]
        return [("استكمال حفظ القرار" if self.pending_historical_decision(item) else
                 "اعتماد إداري — سليم" if plan["historical"] and d == "safe" else
                 "اعتماد إداري — مخالفة" if plan["historical"] else
                 "استكمال التنفيذ" if plan["prior"] else "سليمة — تصحيح الرصد" if d == "safe" and item.get("review_level") == "confirmed" else
                 "تنفيذ المخالفة" if item.get("review_level") == "confirmed" and d == "violation" else "سليمة" if d == "safe" else "مخالفة",
                 f"protect:reviewact:{iid}:{'s' if d == 'safe' else 'v'}:{token}") for d in plan["actions"]]

    def case_file_buttons(self, item):
        if not item.get("proof"):
            return []
        iid, token = item["id"], item["proof"][:10]
        return [("حفظ وطباعة", f"protect:cf:{iid}:save:{token}"),
                ("مشاركة", f"protect:cf:{iid}:share:{token}")]

    def case_export_lines(self, item, *, internal=False):
        # External copy is deliberately a fixed, non-identifying summary. Raw
        # evidence can contain the identities of workers and is never forwarded.
        closure = item.get("administrative_closure") or {}
        closed = closure.get("phase") == "committed" and closure.get("remote_confirmed") is True
        decision = closure.get("verdict") if closed else item.get("corrected_decision") or item.get("decision")
        lines = ["OK | إثبات حالة", "القرار: " + {"safe":"سليم", "violation":"مخالف"}.get(decision, "غير محسوم")]
        if closed:
            lines.append("اعتماد إداري محفوظ دون عقوبة جديدة")
        if decision == "violation":
            lines.extend(self.verified_action_summary(item))
        elif decision == "safe":
            lines.append("لا عقوبة جديدة بموجب قرار السلامة")
        else:
            lines.append("لم يعتمد قرار نهائي")
        stamp = item.get("at")
        if type(stamp) in (int, float) and stamp > 0:
            lines.append("تاريخ الرصد: " + self.saudi_time(stamp))
        if internal:
            sample = self.incident_sample(item) or item.get("review_evidence") or {}
            actor = closure.get("actor_name") if closed else item.get("actor_name")
            lines += ["سري — ليس للنشر", "المجموعة: " + str(self.group_title(item["chat_id"]))[:120],
                      "الحساب: " + str(item.get("sender_name") or "غير متاح")[:100],
                      "صاحب القرار: " + str(actor or "غير موثق")[:100], "القرينة:"]
            evidence = str(sample.get("text") or sample.get("analysis_text") or "غير متاحة")[:1800]
            # Bound each visual paragraph so the existing mobile PDF renderer
            # never receives one unbreakable giant paragraph.
            lines += [evidence[i:i+100] for i in range(0,len(evidence),100)]
        else:
            lines.append("نسخة للمشاركة الخاصة — دون أسماء أو قرائن قد تكشف الهوية")
        return lines

    async def case_file_callback(self, query, bot, uid, data):
        if len(data) != 5 or data[3] not in ("save", "share", "private") or getattr(query.message,"chat_id",None) != uid:
            return
        item = await self.records.incident(bot,data[2],activate=False)
        if (not item or not item.get("proof") or data[4] != item["proof"][:10] or self.records.is_excluded(data[2])
                or item["chat_id"] not in await self.console.allowed(bot,uid,"details")
                or not await self.authorized(bot,uid,item["chat_id"],group_only=True,capability="details")):
            return
        central = self.h["_is_bot_owner"](uid) or item["chat_id"] in await self.console.central_scope(bot,uid)
        internal = data[3] == "private"
        if internal and not central:
            return
        lines = self.case_export_lines(item,internal=internal)
        try:
            if data[3] == "share":
                await bot.send_message(chat_id=uid,text="\n".join(lines),disable_web_page_preview=True)
            else:
                import io
                from bot_reports import pdf_bytes
                raw = await asyncio.to_thread(pdf_bytes,lines,title="إثبات حالة")
                if (item["chat_id"] not in await self.console.allowed(bot,uid,"details")
                        or not await self.authorized(bot,uid,item["chat_id"],group_only=True,capability="details")
                        or (internal and not self.h["_is_bot_owner"](uid) and item["chat_id"] not in await self.console.central_scope(bot,uid))):
                    return
                stream = io.BytesIO(raw); stream.name = "OK-case.pdf"
                # Printable external PDF can be downloaded; a separate central-only
                # protected copy contains the internal evidence and names.
                extra = self.markup([[ ("نسخة أمنية داخلية", f"protect:cf:{item['id']}:private:{item['proof'][:10]}") ]]) if central and not internal else None
                await bot.send_document(chat_id=uid,document=stream,filename=stream.name,caption="سري — ليس للنشر" if internal else "إثبات حالة — قابل للحفظ والطباعة",protect_content=internal,reply_markup=extra)
        except Exception as exc:
            self.trace("case_export",item["chat_id"],result="failed",error=api_failure(exc))
            await query.message.reply_text("تعذر تجهيز الملف أو إرساله؛ لم تتغير المخالفة.")

    async def review_action_callback(self, query, bot, uid, data):
        if len(data)!=5 or data[3] not in ("v","s") or getattr(query.message,"chat_id",None)!=uid:
            return
        iid, token = data[2], data[4]
        decision = "violation" if data[3]=="v" else "safe"
        item = await self.records.incident(bot,iid)
        if not item or not item.get("proof") or item["proof"][:10]!=token or self.records.is_excluded(iid) or self.h["_release_locked"]():
            return
        plan = self.review_action_plan(item,uid)
        if decision not in plan["actions"] or not await self.authorized(bot,uid,item["chat_id"],group_only=True,capability=plan["capability"]):
            await query.message.reply_text("الحالة لم تعد قابلة لهذا الإجراء؛ حدّث القائمة.")
            return
        sample = self.incident_sample(item) or item.get("review_evidence") or {}
        if self.case_visual_required(item,sample):
            seen = self.__dict__.get("_case_photo_seen",{}).get((uid,iid,item["proof"]),0)
            if not seen or time.monotonic()-seen>1800:
                attached = await self.send_review_photo(bot,uid,item)
                await query.message.reply_text("تم إرسال القرينة؛ راجعها ثم أعد اختيار القرار." if attached else "القرينة المرئية غير متاحة؛ لم ينفذ إجراء.")
                return
        self.remember_actor(query.from_user,item["chat_id"])
        reason = ""
        if plan["historical"]:
            count, reason = await self.close_historical_batch(bot,uid,[(iid,item["proof"])],verdict=decision,channel="telegram",defer=True)
            ok = bool(count) and reason == "remote_committed"
        else:
            item["moderator_review"] = True
            ok = await self.decide(bot,item,decision,uid,retry_partial=bool(plan["prior"]),channel="telegram")
        item = (self.state() or {}).get("incidents",{}).get(iid,item)
        self.queue_review_refresh(bot,item)
        origin = self.pending.get(("case",uid,iid))
        if origin and origin.get("expires",0)>time.monotonic():
            receipt = ("سجل طلب الاعتماد وسيستكمل الحفظ تلقائيا." if reason == "checkpoint_queued" else "تم الاعتماد الإداري دون عقوبة جديدة." if ok and plan["historical"] else
                       "أغلقت المراجعة بعد الحذف؛ غادر الحساب قبل التقييد." if ok and departed_case_closed(item) else
                       "تم حفظ القرار واكتملت المعالجة." if ok and self.review_complete(item) else
                       "تم حفظ القرار؛ التنفيذ غير مكتمل." if ok else "لم يتأكد حفظ القرار؛ حدّث الحالة.")
            return await self.cases_page(query,bot,uid,origin["bucket"],origin["page"],origin["scope"],receipt)
        text, _ = self.review_message([iid])
        keyboard = await self.review_controls_for(bot,uid,item)
        await self.h["_panel_replace"](query,text,reply_markup=keyboard,parse_mode="HTML")

    async def historical_review_cases(self, bot, uid, scope=0):
        rows = []
        for row in self.records.summaries():
            legacy_gap = bool(row[4] and not row[5] and not row[6])
            if (not row[6] and not legacy_gap) or (scope and row[1] != scope):
                continue
            item = await self.records.incident(bot, row[0], activate=False)
            if not item or self.records.is_excluded(row[0]) or item.get("corrected_decision"):
                continue
            # Re-evaluate old summary rows with the current pending logic. This
            # makes historical detected-but-unaccounted cases reachable instead
            # of silently leaving them outside the review queue.
            if not incident_pending(item) and not legacy_gap:
                continue
            if not self.historical_eligible(item, uid, legacy_gap=legacy_gap):
                continue
            source = self.sources.get(f"{item['chat_id']}:{item['message_id']}")
            # A currently valid and matching source must be processed normally.
            if source and source.get("proof") == item.get("proof") and item.get("source", {}).get("generation") == self.generation:
                continue
            if not await self.authorized(bot, uid, item["chat_id"], group_only=True, capability="decide"):
                continue
            rows.append((item["id"], item.get("proof")))
        return rows

    async def close_historical_batch(self, bot, uid, snapshot, verdict="violation", channel="telegram", *, defer=False):
        snapshot = list(snapshot)
        async with AsyncExitStack() as stack:
            if not defer:
                await stack.enter_async_context(self.decision_locks.setdefault("__historical_batch__", asyncio.Lock()))
            for iid in sorted({iid for iid, _ in snapshot}):
                await stack.enter_async_context(self.decision_locks.setdefault(iid, asyncio.Lock()))
            return await self._close_historical_batch(bot, uid, snapshot, verdict, channel, defer=defer)

    async def _close_historical_batch(self, bot, uid, snapshot, verdict, channel, *, defer=False):
        """Two-phase, fail-closed historical disposition.

        A historical verdict never asserts a Telegram delete or restriction.
        The batch remains in the queue until its immutable decision intent
        has been remotely confirmed and local finalization has succeeded. Existing records,
        evidence and Telegram action results are not rewritten.
        """
        lock = self.h.get("_release_locked")
        if lock and lock():
            return 0, "release_locked"
        # Resolve first; never overwrite a concurrently corrected or newly executable case.
        changes = []
        for iid, proof in snapshot:
            item = await self.records.incident(bot, iid)
            if not item or self.records.is_excluded(iid):
                continue
            legacy_gap = proof is None
            if proof is not None and item.get("proof") != proof:
                continue
            if not legacy_gap and not incident_pending(item):
                continue
            if not self.historical_eligible(item, uid, legacy_gap=legacy_gap):
                continue
            if item.get("decision") and item["decision"] != verdict:
                continue
            if not await self.authorized(bot, uid, item["chat_id"], group_only=True, capability="decide"):
                continue
            source = self.sources.get(f"{item['chat_id']}:{item['message_id']}")
            if proof is not None and source and source.get("proof") == proof and (item.get("source") or {}).get("generation") == self.generation and not item.get("target_is_admin"):
                continue
            # An unconfirmed request is not an invitation to overwrite its author or verdict.
            previous = item.get("administrative_closure") or {}
            if previous.get("phase") == "checkpoint_pending" and previous.get("proof") == item.get("proof") and previous.get("verdict") != verdict:
                continue
            changes.append((item, copy.deepcopy(item.get("administrative_closure"))))
        if not changes:
            return 0, "none"
        stamp = time.time()
        for item, previous in changes:
            retry = bool(previous and previous.get("phase") == "checkpoint_pending"
                         and previous.get("proof") == item.get("proof") and previous.get("verdict") == verdict
                         and type(previous.get("actor_id")) is int and previous["actor_id"] > 0)
            author = previous["actor_id"] if retry else uid
            item["administrative_closure"] = {
                "closed": False, "phase": "checkpoint_pending", "remote_confirmed": False,
                "actor_id": author, "at": previous.get("at", stamp) if retry else stamp, "kind": "historical_verdict_only",
                "telegram_delete_verified": item.get("results", {}).get("delete") is True,
                "telegram_restrict_verified": item.get("results", {}).get("restrict") is True,
                "prior_status": item.get("status"), "proof": item.get("proof"),
                "verdict": verdict, "actor_name": (previous.get("actor_name") or self.actor_name(author)) if retry else self.actor_name(author), "channel": previous.get("channel", channel) if retry else channel,
            }
        # Persist the pending intent, not an imaginary successful commit.
        # A remote backup of this intent preserves actor, verdict and proof
        # even if the process stops before publishing the final state.
        if defer:
            if not await self.persist(bot, wait_remote=False):
                for item, previous in changes:
                    if previous is None:
                        item.pop("administrative_closure", None)
                    else:
                        item["administrative_closure"] = previous
                return 0, "local_checkpoint_failed"
            for item, _ in changes:
                self.queue_review_refresh(bot, item)
            return len(changes), "checkpoint_queued"
        try:
            final_saved = await self.persist(bot, wait_remote=True)
        except asyncio.CancelledError:
            self.h["save_state"](sync=True)
            self.h["_request_remote_checkpoint"]()
            raise
        except Exception as exc:
            self.h["logger"].warning("security_disposition_checkpoint_failed stage=intent error=%s", type(exc).__name__)
            final_saved = False
        if not final_saved:
            return 0, "remote_commit_unconfirmed"
        for item, _ in changes:
            item["administrative_closure"].update(phase="committed", closed=True, remote_confirmed=True,
                                                   committed_at=time.time())
        if not await self.persist(bot, wait_remote=False):
            # Remote intent is durable; retry local finalization later.
            for item, _ in changes:
                item["administrative_closure"].update(phase="checkpoint_pending", closed=False, remote_confirmed=False)
            return 0, "remote_commit_unconfirmed"
        for item, _ in changes:
            if item.get("proof"):
                self.learn_context(item, verdict, item["administrative_closure"]["actor_id"])
            self.queue_review_refresh(bot, item)
            if item.get("forward_reporter_id") or item.get("forward_reporter_ids"):
                await self.notify_forward_reporters(bot, item)
        learned_saved = await self.persist(bot, wait_remote=False)
        if learned_saved and verdict == "violation":
            for item, _ in changes:
                if self.cross_group_parent_valid(self.state(), item, item["chat_id"], item.get("user_id"), item.get("proof")):
                    item["cross_group_phase"] = "pending"
                    item["cross_group_pending_at"] = time.time()
                    if await self.persist(bot, wait_remote=False):
                        self.queue_duplicate_sweep(bot, item)
        self.h["logger"].info("security_disposition_committed actor=%s count=%s remote_confirmed=true", uid, len(changes))
        return len(changes), "remote_committed"

    async def retry_historical_checkpoints(self, bot):
        """Bounded retry of locally journaled requests; never replay sanctions."""
        if time.monotonic() < getattr(self, "_historical_retry_after", 0):
            return
        pending = {}
        for item in (self.state() or {}).get("incidents", {}).values():
            if not self.pending_historical_decision(item):
                continue
            c = item["administrative_closure"]
            key = (c["actor_id"], c.get("verdict"), c.get("channel") or "telegram")
            if key[1] in ("safe", "violation"):
                pending.setdefault(key, []).append((item["id"], item.get("proof")))
        if not pending:
            return
        keys = list(pending)
        cursor = getattr(self, "_historical_retry_cursor", 0) % len(keys)
        self._historical_retry_cursor = cursor + 1
        author, verdict, channel = keys[cursor]
        snapshot = pending[keys[cursor]]
        # Rotate across actors after a failed attempt.
        self._historical_retry_after = time.monotonic() + 60
        await self.close_historical_batch(bot, author, snapshot[:20], verdict, channel)

    def casebatch_ready(self, item, saved):
        """Eligibility shared by batch button, confirmation and execution.

        Historical dispositions have their own non-punitive workflow. In
        particular, a merely suspected message cannot be bulk-sanctioned.
        """
        if (not item or not incident_pending(item)
                or item.get("corrected_decision") or item.get("context_resolved_by")
                or item.get("cancelled") or item.get("target_is_admin")
                or item.get("pending_operation") or item.get("uncertain_operations")
                or item.get("status") in self.HISTORICAL_UNEXECUTABLE
                or item.get("status") in (
                    "processing", "action_uncertain", "protected_account_no_action",
                    "safe_no_action", "checkpoint_failed",
                )
                or self.mode(item["chat_id"]) == "OFF"
                or not self.incident_sample(item)):
            return False
        if saved:
            if item.get("decision") != "violation":
                return False
        elif item.get("decision") or item.get("review_level") != "confirmed":
            return False
        source = self.sources.get(f"{item['chat_id']}:{item['message_id']}") or {}
        return bool(source.get("proof") == item.get("proof")
                    and (item.get("source") or {}).get("generation") == self.generation)

    async def review_case_rows(self, bot, uid, scope=0, bucket="p"):
        """Canonical index queue; cold evidence is loaded only by the worker."""
        decide = await self.console.allowed(bot, uid, "decide") if bucket == "p" else set()
        execute = await self.console.allowed(bot, uid, "execute")
        hot = (self.state() or {}).get("incidents", {})
        rows = []
        for row in self.records.summaries():
            if not row[6] or (scope and row[1] != scope) or row[1] not in decide | execute:
                continue
            item = hot.get(row[0])
            saved = bool(item.get("decision") or item.get("corrected_decision")) if item else None
            if item:
                if not incident_pending(item): continue
                plan = self.review_action_plan(item,uid)
                if (bucket == "r" and (not saved or row[1] not in execute)) or (bucket == "p" and row[1] not in (decide if plan["capability"] == "decide" else execute)):
                    continue
            if not item and bucket == "r":
                continue
            rows.append((row, item, saved))
        return sorted(rows, key=lambda entry: (entry[0][2], entry[0][0]), reverse=True)

    async def all_review_cases(self, bot, uid, scope=0, bucket="p"):
        return [(row[0], None, None) for row, _item, _saved in await self.review_case_rows(bot, uid, scope, bucket)]

    async def executable_review_cases(self, bot, uid, scope=0):
        return await self.all_review_cases(bot, uid, scope, "p")

    async def run_historical_disposition(self, bot, uid, job_key, snapshot, chat_id, scope):
        try:
            count, result = await self.close_historical_batch(bot, uid, snapshot)
            if count:
                message = (f"✅ اعتمدت وأُرشفت إدارياً {count} حالة تاريخية بعد تأكيد النسخ إلى Telegram.\n"
                           "الحذف والتقييد لم يُنسبا إلى هذا الاعتماد؛ راجع نتائج كل حالة في سجلها.")
            else:
                message = (f"⚠️ لم يُغلق أي سجل ({result}).\n"
                           "القرارات والأدلة محفوظة قدر المتاح؛ ستظل الحالات في المراجعة حتى يثبت الحفظ.")
            await bot.send_message(chat_id, message, reply_markup=self.markup([
                [("فتح المراجعات", f"protect:cases:p:0:{scope}")],
                [("لوحة الحماية", "protect:home")],
            ]))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.h["logger"].exception("security_disposition_failed type=%s", type(exc).__name__)
            try:
                await bot.send_message(chat_id, "⚠️ تعذّر إتمام الاعتماد التاريخي؛ لم يتم إثبات إغلاق الحالات. راجع السجل والنسخ الاحتياطي.")
            except Exception:
                pass
        finally:
            self.casebatch_jobs.pop(job_key, None)

    async def run_casebatch(self, bot, uid, job_key, snapshot, chat_id, scope):
        """Approve every case represented by the pending counter.

        Only eligible verified sources are executed. Unverified records remain
        visible for individual review; no automatic administrative verdict.
        """
        total = len(snapshot)
        completed = administratively_closed = failed = 0
        progress = None
        last_report = 0.0

        def progress_text(done):
            percent = min(100, done * 100 // max(total, 1))
            return ("🛡️ <b>OK | مركز الرصد والحماية</b>\n\n"
                    "<b>جاري اعتماد جميع المخالفات</b>\n"
                    f"<b>{percent}%</b>\n\n"
                    f"📋 تمت معالجة: {done}/{total}\n"
                    f"🟢 تنفيذ مؤكد: {completed}\n"
                    f"🗃️ سبق حسمها: {administratively_closed}\n"
                    f"⚠️ تعذر الحسم: {failed}")

        deferred = self.h.get("_REMOTE_CHECKPOINT_DEFERRED")
        deferred_token = deferred.set(True) if deferred is not None else None
        try:
            try:
                progress = await bot.send_message(chat_id, progress_text(0), parse_mode="HTML")
                self.h.setdefault("_ACTIVE_ADMIN_UI", {})[uid] = (chat_id, progress.message_id)
            except Exception as exc:
                self.h["logger"].warning("security_casebatch_progress_send_failed type=%s", type(exc).__name__)

            for index, (iid, proof, saved) in enumerate(snapshot, 1):
                try:
                    item = await self.records.incident(bot, iid)
                    if not item or self.records.is_excluded(iid):
                        failed += 1
                    elif not incident_pending(item):
                        administratively_closed += 1  # already resolved, not a new execution
                    else:
                        saved = bool(item.get("decision") or item.get("corrected_decision"))
                        if not await self.authorized(bot, uid, item["chat_id"], group_only=True,
                                                     capability="execute" if saved else "decide"):
                            failed += 1
                            continue
                        if not await self.authorized(bot, uid, item["chat_id"], group_only=True, capability="execute"):
                            failed += 1
                            continue
                        if self.casebatch_ready(item, saved) and self.mode(item["chat_id"]) == "ENFORCE":
                            await self.decide(bot, item, "violation", uid, retry_partial=saved)
                            fresh = (self.state() or {}).get("incidents", {}).get(iid) or item
                            if not incident_pending(fresh):
                                completed += 1
                            else:
                                failed += 1
                        else:
                            failed += 1
                            self.h["logger"].info("security_casebatch_manual_review iid=%s reason=source_or_eligibility", iid)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    failed += 1
                    self.h["logger"].exception("security_casebatch_item_failed iid=%s type=%s", iid, type(exc).__name__)

                if progress and (index == total or index % 3 == 0 or time.monotonic() - last_report >= 8):
                    try:
                        await bot.edit_message_text(chat_id=chat_id, message_id=progress.message_id,
                                                    text=progress_text(index), parse_mode="HTML")
                    except Exception:
                        pass
                    last_report = time.monotonic()
                await asyncio.sleep(0)

            try:
                await self.console.update_panel(bot, uid)
            except Exception as exc:
                self.h["logger"].warning("security_batch_panel type=%s", type(exc).__name__)

            remaining = len(await self.all_review_cases(bot, uid, scope, "p"))
            final = ("🛡️ <b>OK | مركز الرصد والحماية</b>\n\n"
                     f"✅ تم حسم: {completed + administratively_closed} من {total}\n"
                     f"🟢 تنفيذ مؤكد على تيليجرام: {completed}\n"
                     f"🗃️ حالات سبق حسمها: {administratively_closed}\n"
                     f"⚠️ تعذر الحسم: {failed}\n"
                     f"📊 المتبقي في عداد المراجعة: {remaining}")
            keyboard = self.markup([[("فتح المراجعة", f"protect:cases:p:0:{scope}")], [("لوحة الحماية", "protect:home")]])
            try:
                if progress:
                    await bot.edit_message_text(chat_id=chat_id, message_id=progress.message_id,
                                                text=final, reply_markup=keyboard, parse_mode="HTML")
                else:
                    sent = await bot.send_message(chat_id, final, reply_markup=keyboard, parse_mode="HTML")
                    self.h.setdefault("_ACTIVE_ADMIN_UI", {})[uid] = (chat_id, sent.message_id)
            except Exception as exc:
                self.h["logger"].warning("security_casebatch_result_delivery_failed type=%s", type(exc).__name__)
            self.h["logger"].info(
                "security_casebatch_finish total=%s completed=%s admin_closed=%s failed=%s remaining=%s",
                total, completed, administratively_closed, failed, remaining)
        finally:
            if deferred is not None and deferred_token is not None:
                deferred.reset(deferred_token)
                if not deferred.get():
                    self.h["_request_remote_checkpoint"]()
            self.casebatch_jobs.pop(job_key, None)

    async def cases_page(self, query, bot, uid, bucket, page, scope=0, notice=""):
        # UI opening must be local and immediate.  Do not perform live admin
        # refreshes before drawing review/history lists; central/explicit grants
        # are already persisted by ProtectionConsole.  Live authorization is
        # checked only when a concrete case action is requested.
        decide_scope = await self.console.allowed(bot, uid, "decide") if bucket == "p" else set()
        execute_scope = await self.console.allowed(bot, uid, "execute") if bucket in ("p", "r") else set()
        allowed = decide_scope | execute_scope if bucket == "p" else execute_scope if bucket == "r" else await self.console.allowed(bot, uid, "details")
        if not allowed:
            await query.answer("لم تتأكد صلاحية الاعتماد أو التنفيذ المطلوبة لهذه الحالات", show_alert=True)
            return

        if bucket in ("p", "r"):
            records = [row for row, _item, _saved in await self.review_case_rows(bot, uid, scope, bucket)]
        else:
            records = [row for row in self.records.summaries()
                       if row[1] in allowed and (not scope or row[1] == scope) and not bool(row[6])]
            records.sort(key=lambda row: (row[2], row[0]), reverse=True)

        page = min(max(0, page), max(0, (len(records)-1)//8))
        rows = []
        for row in records[page*8:page*8+8]:
            iid = row[0]
            if bucket == "p":
                label = "بانتظار المراجعة"
            elif bucket == "h":
                label = "مراجعة مغلقة" if bool(row[5]) else "سجل محفوظ"
            else:
                # r has already been strictly verified above; a detailed label
                # is not worth another remote fetch while drawing the menu.
                label = "تحتاج تدخلاً إدارياً"
            rows.append([(f"{self.group_title(row[1])[:25]} · {label}", f"protect:case:{iid}:{bucket}:{page}:{scope}")])

        if bucket == "h" and self.h["_is_bot_owner"](uid):
            rows.append([("السجلات المستبعدة", "protect:record_list:0")])
        if bucket == "p" and records:
            if self.h["_is_bot_owner"](uid):
                rows.append([("🗃️ مراجعة وإغلاق الحالات التاريخية", f"protect:histbatch:p:{scope}")])
            rows.insert(0, [(f"✅ اعتماد ومعالجة الجميع ({len(records)})", f"protect:casebatch:{bucket}:{scope}")])
        elif bucket == "r":
            ready = await self.all_review_cases(bot, uid, scope, bucket)
            if ready:
                rows.insert(0, [(f"✅ اعتماد ومعالجة الجميع ({len(ready)})", f"protect:casebatch:{bucket}:{scope}")])

        nav = []
        if page:
            nav.append(("السابق", f"protect:cases:{bucket}:{page-1}:{scope}"))
        if (page+1)*8 < len(records):
            nav.append(("التالي", f"protect:cases:{bucket}:{page+1}:{scope}"))
        if nav:
            rows.append(nav)
        rows.append([(f"🔄 تحديث القائمة ({len(records)})", f"protect:cases:{bucket}:{page}:{scope}")])
        rows.append([("رجوع إلى الحماية", "protect:home")])
        title = "مراجعة المحتوى" if bucket == "p" else "حالات تتطلب تدخل الإدارة" if bucket == "r" else "سجل المعالجات"
        heading = "🔎" if bucket == "p" else "⚠️" if bucket == "r" else "📚"
        summary = (f"{heading} {title}\n━━━━━━━━━━━━\n"
                   f"📊 الحالات: {len(records)}   📄 الصفحة: {page+1} من {max(1, (len(records)+7)//8)}\n"
                   "👇 اختر الحالة من الأزرار لعرض الأدلة واتخاذ القرار.")
        if notice:
            summary += f"\nℹ️ {notice}"
        if not await self.h["_panel_replace"](query, summary, reply_markup=self.markup(rows)):
            raise RuntimeError("security_cases_render_unconfirmed")
        self.h["logger"].info("security_cases_rendered uid=%s bucket=%s count=%s page=%s", uid, bucket, len(records), page)

    async def case_page(self, query, bot, uid, iid, bucket, page, scope=0):
        item = await self.records.incident(bot, iid, activate=False)
        allowed = await self.pending_scope(bot, uid, self.review_action_plan(item,uid)["capability"]) if item and incident_pending(item) else await self.console.allowed(bot, uid, "details")
        if not item or item["chat_id"] not in allowed:
            return
        item = await self.records.incident(bot, iid)
        if not item or not item.get("proof"):
            await self.h["_panel_replace"](query, "السجل التاريخي متاح للإغلاق الإداري فقط؛ لا توجد بصمة قرينة قابلة للتنفيذ.", reply_markup=self.markup([[ ("رجوع إلى الحالات", f"protect:cases:{bucket}:{page}:{scope}") ]]))
            return
        text, _ = self.review_message([iid])
        token = item["proof"][:10]
        rows = []
        # Context is carried by the card itself; button length stays below 64 bytes.
        self.pending[("case", uid, iid)] = {"bucket": bucket, "page": page, "scope": scope, "expires": time.monotonic()+1800}
        for key, record in list(self.pending.items()):
            if isinstance(key, tuple) and record.get("expires", 0) < time.monotonic():
                self.pending.pop(key, None)
        plan = self.review_action_plan(item,uid)
        if plan["actions"] and await self.authorized(bot,uid,item["chat_id"],group_only=True,capability=plan["capability"]):
            rows.append(self.review_action_buttons(item,uid))
        if item.get("corrected_decision") == "safe" and item.get("correction_status") == "review_current_restrictions_required" and await self.authorized(bot,uid,item["chat_id"],group_only=True,capability="execute"):
            rows.append([("رفع القيد",f"protect:ca:{iid}:u:{token}")])
        if item["chat_id"] in await self.console.allowed(bot,uid,"details") and (files := self.case_file_buttons(item)):
            rows.append(files)
        if item.get("corrected_decision") == "safe" and item.get("correction_status") == "review_current_restrictions_required":
            text += "\nالرسالة سليمة؛ تحقق من القيود المتبقية وقرارات المجموعة قبل رفعها."
        if self.h["_is_bot_owner"](uid):
            excluded = self.records.is_excluded(iid)
            rows.append([("♻️ استعادة السجل" if excluded else "🗑️ استبعاد السجل", f"protect:record_manage:{iid}")])
        rows.append([("رجوع إلى نفس الصفحة", f"protect:cases:{bucket}:{page}:{scope}")])
        if self.case_visual_required(item,self.incident_sample(item) or item.get("review_evidence") or {}):
            attached = await self.send_review_photo(bot, uid, item)
            text += "\n\n" + ("القرينة المرئية أرسلت بالخاص." if attached else "القرينة المرئية غير متاحة؛ راجع الأصل قبل الاعتماد.")
        await self.h["_panel_replace"](query, text, reply_markup=self.markup(rows), parse_mode="HTML")

    async def dashboard_callback(self, query, context, uid, data):
        action, bot = data[1], context.bot
        if action == "cases":
            if data[2] in ("p", "r", "h"):
                await self.cases_page(query, bot, uid, data[2], int(data[3]), int(data[4]))
        elif action == "case":
            await self.case_page(query, bot, uid, data[2], data[3], int(data[4]), int(data[5]))
        elif action == "ca":
            iid, op, token = data[2:5]
            item = (self.state() or {}).get("incidents", {}).get(iid)
            origin = self.pending.get(("case", uid, iid))
            if (not item or not origin or origin["expires"] < time.monotonic()
                    or token != item["proof"][:10]
                    or not await self.authorized(bot, uid, item["chat_id"], group_only=True, capability="execute" if op in ("u", "r") else "decide")):
                return
            if op in ("v","s","r"):
                return await self.review_action_callback(query,bot,uid,["protect","reviewact",iid,"s" if op=="s" else "v",token])
            self.remember_actor(query.from_user, item["chat_id"])
            if op == "u":
                ok = await self.restore(bot, uid, item["chat_id"], item["user_id"])
                await self.cases_page(query, bot, uid, origin["bucket"], origin["page"], origin["scope"],
                                      "تأكد رفع القيد." if ok else "لم يتأكد رفع القيد؛ راجع صلاحيات المجموعة.")
                return
        else:
            allowed = await self.scoped_groups(bot, uid)
            rows, text = [], ""
            if action in ("groups", "restricted"):
                allowed = sorted(await self.console.allowed(bot, uid, "execute"))
                page = max(0, int(data[2]))
                page = min(page, max(0, (len(allowed)-1)//8))
                for cid in allowed[page*8:page*8+8]:
                    dest = f"protect:group:{cid}:{page}" if action == "groups" else f"protect:accounts:{cid}:0"
                    rows.append([(self.group_title(cid)[:36], dest)])
                nav = []
                if page: nav.append(("السابق", f"protect:{action}:{page-1}"))
                if (page+1)*8 < len(allowed): nav.append(("التالي", f"protect:{action}:{page+1}"))
                if nav: rows.append(nav)
                text = "إدارة حماية المجموعات" if action == "groups" else "الحسابات المقيدة: اختر المجموعة"
            elif action == "reporthub":
                rows = []
                if await self.console.allowed(bot, uid, "details"):
                    label = "📊 تقرير أمني شامل PDF" if self.h["_is_bot_owner"](uid) else "📎 تقرير المخالفات والقرائن PDF"
                    rows.append([(label, "protect:export")])
                if self.h["_is_bot_owner"](uid):
                    rows.append([("🌙 إعدادات التقرير الليلي الشامل", "protect:daily_settings")])
                text = "تقارير الحماية — سري للاستخدام الإداري"
            elif action == "settingshub":
                if self.h["_is_bot_owner"](uid) or await self.console.central_scope(bot, uid) == self.console.groups():
                    rows.append([("سجل المعرفة وتصحيحاتها", "protect:knowledge:0")])
                if self.h["_is_bot_owner"](uid):
                    rows.extend([[ ("إعدادات جميع المجموعات", "protect:central:0") ],
                                 [("عرض الإنجازات للمشرفين وملاك المجموعات: "+("مفعّل" if self.console.managers_enabled() else "متوقف"), "protect:managers:toggle")],
                                 [("عرض الإنجازات للجمهور: "+("مفعّل" if self.console.public_enabled() else "متوقف"), "protect:public:toggle")],
                                 [("إيقاف الحماية فورًا", "protect:stop")]])
                text = "إعدادات الحماية المركزية"
            rows.append([("رجوع إلى الحماية", "protect:home")])
            await self.h["_panel_replace"](query, text, reply_markup=self.markup(rows))

    def central_keyboard(self):
        state = self.state() or {}
        cleanup = state.get("cross_group_cleanup_enabled") is True
        monitor = state.get("defaults", {}).get("monitor_new_groups", True)
        return self.markup([
            [("🟢 تفعيل الحماية لجميع المجموعات", "protect:bulk_prompt:ENFORCE")],
            [("🔴 تعطيل الحماية لجميع المجموعات", "protect:central_off_confirm")],
            [("التنظيف الرجعي لنفس الحساب: " + ("مفعّل" if cleanup else "متوقف"), "protect:central_cross_confirm")],
            [("📋 حالة التفعيل والصلاحيات", "protect:central_groups:0")],
            [("⚙️ صلاحيات البوت واستثناء المجموعات", "protect:central_groups:0")],
            [("↩️ رجوع إلى إعدادات الحماية", "protect:settingshub")],
        ])

    async def central_group_capabilities(self, bot, *, refresh=False):
        """Short-lived display cache; every bulk action refreshes permissions."""
        now = time.monotonic()
        if not refresh and self.central_status_cache is not None and now - self.central_status_at < 20:
            return self.central_status_cache
        state = self.state() or {}
        chats = [
            (int(cid), chat)
            for cid, chat in self.h["known_chats"].items()
            if chat.get("type") in ("group", "supergroup")
        ]
        try:
            bot_id = bot.id
        except Exception:
            bot_id = (await bot.get_me()).id
        semaphore = asyncio.Semaphore(5)
        central_excluded = set(state.get("central_excluded", ()))
        central_excluded.update(state.get("cross_group_excluded", ()))

        async def check(cid, chat):
            async with semaphore:
                record = state.get("groups", {}).get(str(cid), {})
                excluded = str(cid) in central_excluded
                try:
                    actual = await bot.get_chat(cid)
                    member = await bot.get_chat_member(cid, bot_id)
                except Exception:
                    return {
                        "cid": cid, "title": chat.get("title", str(cid)),
                        "excluded": excluded, "present": False, "monitor": False,
                        "enforce": False, "reason": "\u062a\u0639\u0630\u0631 \u0627\u0644\u062a\u062d\u0642\u0642 \u0645\u0646 \u0648\u0635\u0648\u0644 \u0627\u0644\u0628\u0648\u062a",
                        "mode": self.mode(cid), "reviewed": False,
                    }
                status = getattr(member, "status", "left")
                present = status in ("member", "administrator", "creator")
                is_supergroup = getattr(actual, "type", None) == "supergroup"
                is_admin = status in ("administrator", "creator")
                can_delete = getattr(member, "can_delete_messages", False) is True
                can_restrict = getattr(member, "can_restrict_members", False) is True
                reviewed = record.get("monitor_reviewed") is True
                reasons = (
                    (not present, "\u0627\u0644\u0628\u0648\u062a \u0644\u064a\u0633 \u0639\u0636\u0648\u0627\u064b \u0641\u064a \u0627\u0644\u0645\u062c\u0645\u0648\u0639\u0629"),
                    (present and not is_supergroup, "\u064a\u062a\u0637\u0644\u0628 \u0645\u062c\u0645\u0648\u0639\u0629 \u0641\u0627\u0626\u0642\u0629"),
                    (present and is_supergroup and not is_admin, "\u0627\u0644\u0628\u0648\u062a \u0644\u064a\u0633 \u0645\u0634\u0631\u0641\u0627\u064b"),
                    (is_admin and not can_delete, "\u0646\u0642\u0635 \u0635\u0644\u0627\u062d\u064a\u0629 \u062d\u0630\u0641 \u0627\u0644\u0631\u0633\u0627\u0626\u0644"),
                    (is_admin and can_delete and not can_restrict, "\u0646\u0642\u0635 \u0635\u0644\u0627\u062d\u064a\u0629 \u062a\u0642\u064a\u064a\u062f \u0627\u0644\u0623\u0639\u0636\u0627\u0621"),
                )
                reason = next((label for condition, label in reasons if condition), "\u0645\u0624\u0647\u0644")
                return {
                    "cid": cid, "title": chat.get("title", str(cid)),
                    "excluded": excluded, "present": present, "monitor": present,
                    "enforce": present and is_supergroup and is_admin and can_delete and can_restrict,
                    "reason": reason, "mode": self.mode(cid), "reviewed": reviewed,
                }

        self.central_status_cache = await asyncio.gather(*(check(cid, chat) for cid, chat in chats))
        self.central_status_at = time.monotonic()
        return self.central_status_cache

    async def apply_bulk_mode(self, bot, mode):
        if mode not in ("MONITOR", "ENFORCE"):
            return {"ok": False, "reason": "invalid_mode", "changed": 0}
        requested_generation = self.generation
        report = await self.central_group_capabilities(bot, refresh=True)
        if requested_generation != self.generation or self.h["_release_locked"]():
            return {"ok": False, "reason": "operation_cancelled", "changed": 0}
        latest = self.state() or {}
        excluded_now = set(latest.get("central_excluded", ())) | set(
            latest.get("cross_group_excluded", ())
        )
        eligible = [
            item for item in report
            if str(item["cid"]) not in excluded_now
            and item.get("monitor" if mode == "MONITOR" else "enforce")
        ]
        if not eligible:
            return {"ok": False, "reason": "no_group_with_verified_permissions", "changed": 0,
                    "skipped": len(report), "eligible": 0}
        async with self.central_lock:
            if requested_generation != self.generation or self.h["_release_locked"]():
                return {"ok": False, "reason": "operation_cancelled", "changed": 0}
            latest = self.state() or {}
            excluded_now = set(latest.get("central_excluded", ())) | set(
                latest.get("cross_group_excluded", ())
            )
            eligible = [
                item for item in eligible
                if str(item["cid"]) not in excluded_now
            ]
            if not eligible:
                return {"ok": False, "reason": "all_groups_excluded_or_unavailable", "changed": 0,
                        "skipped": len(report), "eligible": 0}
            return await self._commit_bulk_mode(bot, mode, eligible, report)

    async def _commit_bulk_mode(self, bot, mode, eligible, report):
        state = self.initialized()
        previous_groups = copy.deepcopy(state["groups"])
        previous_enabled = state["enabled"]
        previous_emergency_stop = state.get("emergency_stop", False)
        previous_armed = set(self.armed)
        previous_generation = self.generation
        for item in eligible:
            group = state["groups"].setdefault(
                str(item["cid"]), {"mode": "OFF", "monitor_reviewed": False}
            )
            group["mode"] = mode
            if mode == "MONITOR":
                group["monitor_reviewed"] = False
            self.armed.discard(item["cid"])
        if eligible:
            state["enabled"] = True
            state["emergency_stop"] = False
        self.generation += 1
        ok = await self.persist(bot)
        if not ok:
            state["groups"] = previous_groups
            state["enabled"] = previous_enabled
            state["emergency_stop"] = previous_emergency_stop
            self.armed = previous_armed
            self.generation = previous_generation
            self.h["save_state"](sync=True)
            return {"ok": False, "reason": "checkpoint_unconfirmed", "changed": 0, "eligible": len(eligible)}
        if self.generation != previous_generation + 1 or self.h["_release_locked"]():
            return {"ok": False, "reason": "operation_cancelled", "changed": 0}
        if mode == "ENFORCE":
            self.armed.update(item["cid"] for item in eligible)
        self.central_status_cache = None
        return {"ok": True, "changed": len(eligible), "skipped": len(report) - len(eligible), "eligible": len(eligible)}

    async def stop_all(self, bot):
        """Emergency stop invalidates queued enforcement before awaiting storage."""
        state = self.initialized()
        self.generation += 1
        self.armed.clear()
        state["enabled"] = False
        state["emergency_stop"] = True
        self.central_status_cache = None
        async with self.central_lock:
            ok = await self.persist(bot)
        return {"ok": ok, "groups": len(state["groups"])}

    async def central_page(self, query, bot, action="central", page=0):
        state = self.state() or {}
        groups = [
            chat for chat in self.h["known_chats"].values()
            if chat.get("type") in ("group", "supergroup")
        ]
        if action == "central":
            active = self.active_group_ids()
            requested = sum(
                1 for cid, chat in self.h["known_chats"].items()
                if chat.get("type") in ("group", "supergroup")
                and (state.get("groups", {}).get(str(cid), {}).get("mode") == "ENFORCE")
            )
            title = ("🛡️ OK | مركز إدارة النشر وحماية المحتوى\n"
                     "⚙️ التحكم المركزي بالحماية\n━━━━━━━━━━━━\n"
                     f"👥 المجموعات: {len(groups)}\n"
                     f"🟢 جاهزة حسب آخر تحقق: {len(active)}\n"
                     f"⚠️ مطلوبة ولم تعمل: {max(0, requested - len(active))}\n"
                     f"🔴 غير مفعّلة: {max(0, len(groups) - requested)}\n"
                     f"🧠 ذكاء النصوص: {self.free_ai.status_label()}\n"
                     f"🖼️ ذكاء الصور: {self.free_ai.image_status_label()}\n"
                     "━━━━━━━━━━━━\n"
                     "اختر الإجراء من الأزرار أدناه.")
            await self.h["_panel_replace"](query, title, reply_markup=self.central_keyboard())
            return
        report = await self.central_group_capabilities(bot)
        report.sort(key=lambda item: str(item["title"]).casefold())
        page = max(0, min(page, max(0, (len(report) - 1) // 10)))
        selected = report[page * 10 : page * 10 + 10]
        eligible = sum(1 for item in report if not item["excluded"] and item["enforce"])
        excluded = sum(1 for item in report if item["excluded"])
        unavailable = sum(1 for item in report if not item["present"])
        total = len(report)
        lines = [
            "🛡️ OK | حالة تفعيل الحماية",
            "━━━━━━━━━━━━",
            f"👥 إجمالي المجموعات: {total}",
            f"🟢 جاهزة بعد التحقق: {len(self.active_group_ids())}",
            f"✅ تملك الصلاحيات: {eligible}   ⚪ مستثناة: {excluded}",
            f"⚠️ تعذر التحقق/الوصول: {unavailable}",
            f"📄 الصفحة {page + 1} من {max(1, (total + 9) // 10)}",
            "━━━━━━━━━━━━",
            "👇 اختر المجموعة لعرض حالتها وصلاحياتها أو تغيير الاستثناء.",
        ]
        rows = []
        for item in selected:
            label = item["title"][:32]
            if item["excluded"]:
                result = "\u0645\u0633\u062a\u062b\u0646\u0627\u0629"
            elif item["cid"] in self.active_group_ids():
                result = "الحماية جاهزة"
            elif item["enforce"]:
                result = "الحماية غير مفعّلة"
            else:
                result = item["reason"]
            marker = "⚪" if item["excluded"] else "🟢" if item["cid"] in self.active_group_ids() else "🔴"
            rows.append(
                [(f"{marker} {label} · {result[:18]}", f"protect:group:{item['cid']}")]
            )
            rows.append(
                [
                    (
                        "\u0625\u0639\u0641\u0627\u0621 \u0645\u0646 \u0627\u0644\u062a\u0641\u0639\u064a\u0644" if not item["excluded"] else "\u0625\u062f\u0631\u0627\u062c \u0641\u064a \u0627\u0644\u062a\u0641\u0639\u064a\u0644",
                        f"protect:central_exclude:{item['cid']}:{page}",
                    )]
            )
        nav = []
        if page:
            nav.append(("\u25c0\ufe0f", f"protect:{action}:{page - 1}"))
        if (page + 1) * 10 < len(report):
            nav.append(("\u25b6\ufe0f", f"protect:{action}:{page + 1}"))
        if nav:
            rows.append(nav)
        rows.append([("\u21a9\ufe0f \u0631\u062c\u0648\u0639", "protect:central:0")])
        await self.h["_panel_replace"](query, "\n".join(lines), reply_markup=self.markup(rows))

    def daily_pending_page(self, page=0):
        candidates = [(iid, item) for iid, item in (self.state() or {}).get("incidents", {}).items()
                      if (item.get("decision") is None and item.get("status") != "protected_account_no_action") or (
                          item.get("decision") == "violation" and item.get("status") in (
                              "action_incomplete", "action_uncertain", "deleted_restriction_unavailable", "source_capture_required")
                      )]
        # A confirmed violation with any missing action is also shown, except
        # cases deliberately review-only or already corrected to safe.
        candidates += [(iid, item) for iid, item in (self.state() or {}).get("incidents", {}).items()
                       if item.get("decision") == "violation" and not item.get("corrected_decision") == "safe"
                       and item.get("executed_at") and (
                           item.get("results", {}).get("delete") is not True or
                           item.get("results", {}).get("restrict") is not True)
                       and not item.get("status") in ("review_only", "source_unverified", "protected")]
        candidates = list(dict(candidates).items())
        candidates = [(iid, item) for iid, item in candidates if item.get("corrected_decision") != "safe"]
        candidates.sort(key=lambda x:x[1].get("at",0), reverse=True)
        page = max(0, min(page, max(0,(len(candidates)-1)//8)))
        rows = []
        for i,(iid,item) in enumerate(candidates[page*8:page*8+8],page*8+1):
            status = "إجراء غير مكتمل" if item.get("decision") else "بانتظار القرار"
            rows.append([(f"{i}. {self.group_title(item['chat_id'])[:27]} · {status}", f"protect:dv:{iid}:{page}")])
        nav=[]
        if page: nav.append(("◀️ السابق",f"protect:daily_pending:{page-1}"))
        if (page+1)*8 < len(candidates): nav.append(("التالي ▶️",f"protect:daily_pending:{page+1}"))
        if nav: rows.append(nav)
        rows.append([("↩️ التقرير اليومي", "protect:daily_settings")])
        return (f"📋 مراجعات الحماية المعلقة\n━━━━━━━━━━━━\n"
                f"🟠 تحتاج قراراً أو إجراءً: {len(candidates)}\n"
                f"📄 الصفحة {page+1} من {max(1,(len(candidates)+7)//8)}\n"
                "👇 اختر الحالة للاطلاع على تفاصيلها. التنفيذ يتطلب مصدراً موثقاً وصلاحيات سارية.",
                self.markup(rows))

    def daily_settings_page(self, uid):
        daily = self.h["daily_reports"]
        cfg = daily.settings()
        owner = self.h["_is_bot_owner"](uid)
        muted = str(uid) in cfg["muted"]
        rows = [[("📋 المراجعات المعلقة", "protect:daily_pending:0")]]
        if owner:
            rows += [[("تقارير المالك: " + ("مفعلة" if cfg["owner_enabled"] else "متوقفة"), "protect:daily_toggle:owner")],
                     [("تقارير المساعدين: " + ("مفعلة" if cfg["assistants_enabled"] else "متوقفة"), "protect:daily_toggle:assistants")]]
        rows.append([("تشغيل تقاريري" if muted else "إيقاف تقاريري", "protect:daily_toggle:personal")])
        rows.append([("↩️ مجموعات الحماية", "protect:home:0")])
        return ("📊 التقرير اليومي للحماية\n━━━━━━━━━━━━\n"
                "🕛 موعد التقرير: 00:00 بتوقيت السعودية\n"
                "📆 الفترة: اليوم السابق\n"
                "🔐 المستلمون: الإدارة المخولة\n"
                "ℹ️ عند توقف الخدمة يتأخر الإرسال حتى عودتها.",
                self.markup(rows))

    async def daily_toggle(self, bot, uid, option):
        daily = self.h["daily_reports"]
        cfg = daily.settings()
        if option not in ("personal","personal_off") and not self.h["_is_bot_owner"](uid):
            return False
        if option in ("personal","personal_off"):
            previous = list(cfg["muted"])
            muted = set(previous)
            if option == "personal_off" or str(uid) not in muted: muted.add(str(uid))
            else: muted.discard(str(uid))
            key = "muted"
            cfg[key] = sorted(muted)
        elif option in ("owner","assistants"):
            key = option + "_enabled"
            previous = cfg[key]
            cfg[key] = not previous
        else:
            return False
        if await self.persist(bot):
            return True
        cfg[key] = previous
        self.h["save_state"](sync=True)
        return False

    async def callback(self, update, context):
        query = update.callback_query
        key = query.from_user.id
        inflight = self.__dict__.setdefault("_ui_inflight", set())
        if key in inflight:
            try:
                await query.answer("OK | طلبك قيد التنفيذ")
            except Exception:
                pass
            return
        inflight.add(key)
        self.h["logger"].info("security_callback uid=%s action=%s", query.from_user.id, query.data.split(":")[:3])
        try:
            try:
                await query.answer()
            except Exception:
                pass
            return await self._callback_once(update, context)
        finally:
            inflight.discard(key)

    async def _callback_once(self, update, context):
        query = update.callback_query
        uid, data = query.from_user.id, query.data.split(":")
        if await self.console.allowed(context.bot, uid, "live"):
            self.h["global_settings"].setdefault("security_actor_names", {})[str(uid)] = str(query.from_user.full_name)[:80]
        async def answer(*args, **kwargs):
            try:
                if args and args[0]:
                    return await query.message.reply_text("🛡️ OK | مركز الرصد والحماية\n" + str(args[0]))
                return None
            except Exception as exc:
                message = str(exc).lower()
                if exc.__class__.__name__ == "BadRequest" and any(value in message for value in ("query is too old", "query id is invalid", "response timeout expired")):
                    self.h["logger"].warning("protection_callback_ack result=expired action=%s", data[1])
                    return None
                raise
        if query.message.chat_id != uid or (self.h["_release_locked"]() and data[1] != "close_ui"):
            await answer("غير متاح هنا", show_alert=True)
            return
        # Security-panel access is capability based.  Do not place a global
        # owner-only gate here: the owner/system manager are trusted through
        # BOT_OWNER_IDS, while executive supervisors are admitted only to the
        # security capabilities explicitly granted to them.  Individual routes
        # below enforce live/details/decide/execute, and owner-only management
        # functions remain protected inside _callback().
        panel = self.console.panels().get(str(uid), {})
        if data[1] == "close_ui":
            # Unified Close semantics across protection menus: this is never Back.
            # Retire the current workspace/canonical panel and recreate exactly one
            # fresh security panel at the bottom of the private chat.
            try:
                if query.message.message_id != panel.get("message_id"):
                    try:
                        await query.message.delete()
                    except Exception:
                        try:
                            await query.edit_message_reply_markup(reply_markup=None)
                        except Exception:
                            pass
                async with self.console.user_lock(uid):
                    await self.console.remove_panel(context.bot, uid, workspace=True)
                    self.console.resume_delivery(uid)
                    ok = await self.console.update_panel(context.bot, uid, explicit=True)
                if not ok:
                    await query.message.reply_text("⚠️ OK | تعذر إعادة فتح اللوحة الأمنية الآن. اكتب ox.")
            except Exception:
                self.h["logger"].exception("security_close_reopen_failed uid=%s", uid)
            return
        if data[1] == "live":
            if len(data) < 3 or not await self.console.allowed(context.bot, uid, "live"):
                await answer("لا تملك صلاحية اللوحة.")
                return
            await answer()
            if data[2] == "close":
                if str(query.message.message_id) == str(panel.get("message_id")):
                    async with self.console.user_lock(uid):
                        await self.console.remove_panel(context.bot, uid, workspace=True)
                    self.h.get("_ACTIVE_ADMIN_UI", {}).pop(uid, None)
            elif data[2] == "hide":
                if not self.console.always_visible(uid):
                    await self.console.remove_panel(context.bot, uid)
            elif data[2] in ("theme", "style", "layout", "report", "delegates"):
                if not await self.console.allowed(context.bot, uid, "live"):
                    await answer("لا تملك صلاحية عرض لوحة الحماية.")
                    return
                if data[2] == "theme":
                    workspace = await self.console.workspace(query, context.bot, uid)
                    if not workspace:
                        await answer("تعذر فتح الخيارات الآن؛ حاول بعد قليل.")
                        return
                    try:
                        await workspace.edit_message_text(text="🎨 OK | خيارات اللوحة", reply_markup=self.markup([[ ("⚪ كلاسيكي", "protect:live:layout:classic"), ("🟣 مطور", "protect:live:layout:modern") ]] + [[(label, "protect:live:style:" + key)] for key, label in (("original", "🟠 المظهر الأصلي"), ("night", "🌙 الأمني الليلي"), ("blue", "🔵 الأزرق التقني"), ("emerald", "🟢 الزمردي"))] + [[("❌ إغلاق", "protect:close_ui")]]))
                    except Exception as exc:
                        if "not modified" not in str(exc).lower():
                            raise
                elif data[2] == "style" and len(data) == 4 and data[3] in ("original", "night", "blue", "emerald"):
                    panel["theme"] = data[3]
                    note = await query.message.reply_text("🎨 OK | جاري تطبيق مظهر اللوحة…")
                    if await self.persist(context.bot, wait_remote=False):
                        ok = await self.console.update_panel(context.bot, uid, explicit=True)
                        try: await note.edit_text("✅ OK | تم تطبيق مظهر اللوحة." if ok else "⚠️ OK | حُفظ المظهر وتعذر تحديث الصورة الآن.")
                        except Exception: pass
                elif data[2] == "layout" and len(data) == 4 and data[3] in ("classic", "modern"):
                    if not panel or not panel.get("message_id"):
                        return
                    panel["layout"] = data[3]
                    note = await query.message.reply_text("🎨 OK | جاري تطبيق تصميم اللوحة…")
                    if await self.persist(context.bot, wait_remote=False):
                        ok = await self.console.update_panel(context.bot, uid, explicit=True)
                        try: await note.edit_text("✅ OK | تم تطبيق تصميم اللوحة." if ok else "⚠️ OK | حُفظ التصميم وتعذر تحديث الصورة الآن.")
                        except Exception: pass
                elif data[2] == "report":
                    progress = await query.message.reply_text("📊 OK | جاري إعداد التقرير… 10%\nبدء جمع البيانات")
                    async def build_report():
                        try:
                            await self.console.export(query, context.bot, uid, progress_message=progress)
                            self.h["logger"].info("security_panel_report_finished uid=%s", uid)
                        except Exception:
                            self.h["logger"].exception("security_panel_report_failed")
                            try: await progress.edit_text("❌ OK | تعذر إعداد أو إرسال التقرير الأمني؛ تم تسجيل الخطأ.")
                            except Exception: pass
                    self.h["_background_task"](build_report(), service=True)
                elif data[2] == "delegates" and self.h["_is_bot_owner"](uid):
                    workspace = await self.console.workspace(query, context.bot, uid)
                    if workspace:
                        await self.console.access_page(workspace, context.bot, uid)
                    else:
                        await answer("تعذر فتح مساحة الإدارة؛ حاول مجدداً.")
            elif data[2] == "invite":
                if not await self.console.allowed(context.bot, uid, "live"):
                    await answer("لا تملك صلاحية عرض لوحة الحماية.")
                    return
                await self.console.open(update, context)
            elif data[2] == "open":
                feedback = await query.message.reply_text("🔄 OK | جاري تحديث لوحة الحماية…")
                async with self.console.user_lock(uid):
                    self.console.resume_delivery(uid)
                    await self.console.recover_panel(context.bot, uid, query.message)
                    ok = await self.console.update_panel(context.bot, uid, explicit=True)
                try:
                    await feedback.edit_text("✅ OK | تم تحديث لوحة الحماية." if ok else "⚠️ OK | تعذر تحديث اللوحة الآن؛ أعد المحاولة بعد قليل.")
                except Exception:
                    pass
            return
        if data[1] == "cases" and len(data) >= 5 and str(query.message.message_id) == str(panel.get("message_id")):
            allowed = (await self.console.allowed(context.bot, uid, "decide") | await self.console.allowed(context.bot, uid, "execute")) if data[2] == "p" else await self.console.allowed(context.bot, uid, "execute") if data[2] == "r" else await self.console.allowed(context.bot, uid, "details")
            if not allowed:
                await answer("انتهت صلاحية الوصول", show_alert=True)
                await self.console.remove_panel(context.bot, uid)
                return
            await answer()
            try:
                # Send the final cases screen in one operation.  Using a
                # placeholder workspace here made Telegram show the text first
                # and the keyboard later (or only after a second press).
                await self.cases_page(query, context.bot, uid, data[2], int(data[3]), int(data[4]))
                active = self.h.get("_ACTIVE_ADMIN_UI", {}).get(uid)
                if active and active[0] == uid and active[1] != panel.get("message_id"):
                    panel["workspace_id"] = active[1]
            except Exception:
                self.h["logger"].exception("security_panel_cases_failed bucket=%s", data[2])
                label = {"p": "قائمة مراجعة المخالفات", "r": "حالات تدخل الإدارة", "h": "سجل إجراءات الحماية"}.get(data[2], "القائمة المطلوبة")
                await query.message.reply_text(f"⚠️ OK | تعذر فتح {label}. تم تسجيل الخطأ.")
            return
        if data[1] in ("daily_open", "daily_mute"):
            if not await self.h["daily_reports"].eligible(context.bot, uid) or not await self.h["_can_use_admin_panel"](context.bot, uid, enter=True):
                await answer("غير مصرح لك", show_alert=True)
                return
            await answer()
            if data[1] == "daily_mute":
                ok = await self.daily_toggle(context.bot,uid,"personal_off")
                await query.message.reply_text("تم إيقاف تقاريرك اليومية." if ok else "لم يتأكد حفظ الإيقاف.")
                return
            workspace = await self.console.workspace(query, context.bot, uid)
            if workspace:
                await self.cases_page(workspace, context.bot, uid, "p", 0)
            return
        active = self.h.get("_ACTIVE_ADMIN_UI", {}).get(uid)
        review_action = data[1] in ("ack", "decision", "resume", "open", "forwardreport", "reviewact", "cf")
        if (
            active
            and not review_action
            and active != (query.message.chat_id, query.message.message_id)
            and str(query.message.message_id) != str(panel.get("message_id"))
        ):
            try:
                await query.edit_message_reply_markup(reply_markup=None)
            except Exception:
                pass
            await answer("هذه واجهة قديمة؛ استخدم أحدث مساحة عمل.")
            return
        await answer()
        try:
            await self._callback(query, context, uid, data)
        except Exception as exc:
            self.h["logger"].exception("protection_ui action=%s type=%s", data[1], type(exc).__name__)
            await query.message.reply_text(OK_IDENTITY + "\n" + (
                "تعذر إعداد أو إرسال ملف PDF؛ لم يتأكد إرسال تقرير. سبب الفشل مسجل للإدارة."
                if data[1] == "export" else "تعذر إتمام الطلب؛ لم يتأكد نجاحه. سبب الفشل مسجل للإدارة."))

    async def _callback(self, query, context, uid, data, *, notice=""):
        action = data[1]
        if action == "cf":
            return await self.case_file_callback(query,context.bot,uid,data)
        if action == "reviewact":
            return await self.review_action_callback(query,context.bot,uid,data)
        if action in ("record_home", "record_manage", "record_apply", "record_list"):
            if not self.h["_is_bot_owner"](uid):
                return
            bot = context.bot
            if action == "record_home":
                return await self.h["_panel_replace"](query, "إدارة السجلات | اختر المسار. الاستبعاد لا يحذف الأدلة ولا يرفع القيود.", reply_markup=self.markup([[ ("السجلات المعلقة", "protect:cases:p:0:0") ], [("سجل المعالجات", "protect:cases:h:0:0")], [("السجلات المستبعدة", "protect:record_list:0")], [("إغلاق إداري للحالات التاريخية", "protect:histbatch:p:0")], [("رجوع", "protect:home")]]))
            if action == "record_list":
                page = max(0, int(data[2]))
                ids = sorted(k for k,v in self.records.management().items() if v.get("excluded"))
                rows = [[(iid, f"protect:record_manage:{iid}")] for iid in ids[page*8:page*8+8]]
                if page: rows.append([("السابق", f"protect:record_list:{page-1}")])
                if (page+1)*8 < len(ids): rows.append([("التالي", f"protect:record_list:{page+1}")])
                rows.append([("رجوع", "protect:home")])
                return await self.h["_panel_replace"](query, f"السجلات المستبعدة: {len(ids)}", reply_markup=self.markup(rows))
            iid = data[2]
            item = await self.records.incident(bot, iid, activate=False)
            if not item: return
            excluded = self.records.is_excluded(iid)
            if action == "record_manage":
                op = "restore" if excluded else "exclude"
                return await self.h["_panel_replace"](query, "تأكيد استعادة السجل؟" if excluded else "تأكيد استبعاد سجل خاطئ أو مكرر؟ لا يرفع القيد ولا يحذف القرينة أو المعرفة.", reply_markup=self.markup([[ ("تأكيد", f"protect:record_apply:{iid}:{op}") ], [("رجوع", "protect:home")]]))
            op = data[3]
            if op not in ("restore", "exclude") or excluded == (op == "exclude"): return
            lock = self.decision_locks.setdefault(iid, asyncio.Lock())
            async with lock:
                if self.records.is_excluded(iid) == (op == "exclude"): return
                entry = self.records.management().setdefault(iid, {})
                old = copy.deepcopy(entry)
                entry.update(excluded=op == "exclude", actor_id=uid, at=time.time(), reason="administrative_record_management")
                entry.setdefault("history", []).append({"operation":op,"actor_id":uid,"at":entry["at"]})
                if not await self.persist(bot, wait_remote=False):
                    entry.clear(); entry.update(old)
                    return await self.h["_panel_replace"](query, "تعذر حفظ القرار محلياً.", reply_markup=self.markup([[ ("رجوع", "protect:home") ]]))
            return await self.h["_panel_replace"](query, "تم حفظ القرار محلياً وتحديث الإحصائيات؛ النسخ البعيد مجدول.", reply_markup=self.markup([[ ("السجلات المستبعدة", "protect:record_list:0") ], [("رجوع", "protect:home")]]))
        central = await self.central(context.bot, uid)
        if not self.h["_is_bot_owner"](uid):
            review_actions = {"home", "cases", "case", "ca", "casebatch", "casebatch_apply", "histbatch", "histbatch_apply", "export", "open", "ack", "decision", "resume", "forwardreport", "close_ui"}
            # p=review, r=intervention, h=processed history.  h is part of
            # the security panel and must be available to authorized security
            # staff just like the visible button that emits protect:cases:h.
            if action not in review_actions or (action == "cases" and (len(data) < 3 or data[2] not in ("p", "r", "h"))) or (action == "case" and (len(data) < 4 or data[3] not in ("p", "r", "h"))):
                return
        owner_only = {"access", "settingshub", "knowledge", "entry", "rules", "rule", "batch", "public", "managers", "central", "central_groups", "central_status", "bulk_prompt", "bulk_apply", "central_off", "central_off_confirm", "central_exclude", "central_default", "central_cross_confirm", "central_cross_apply", "stop", "cross_master", "targets", "daily_settings", "daily_toggle", "dv", "dd"}
        if action in owner_only and not self.h["_is_bot_owner"](uid):
            return await self.h["_panel_replace"](query, "🛡️ OK | هذه الوظيفة مخصصة للإدارة العليا.", reply_markup=await self.navigation(context.bot, uid))
        if action in ("public", "managers"):
            if self.h["_is_bot_owner"](uid):
                state = self.initialized()
                setting = "public_achievements" if action == "public" else "manager_achievements"
                old = state.get(setting, True)
                state[setting] = not (old is True)
                if not await self.persist(context.bot):
                    if setting in state:
                        if old is True or old is False:
                            state[setting] = old
                        else:
                            state.pop(setting, None)
                    self.h["save_state"](sync=True)
                else:
                    self.console.dirty = True
                await self.dashboard_callback(query, context, uid, ["protect", "settingshub"])
            return
        if action == "forwardreport":
            # Source-less moderator reports are review tickets, not incidents.
            # Only system-wide reviewers receive these unscoped alerts and may
            # classify them.  A violation decision teaches the content but never
            # fabricates deletion/restriction of an unavailable Telegram source.
            if len(data) != 4 or uid not in await self.unscoped_report_reviewers(context.bot):
                return
            rid, op = data[2], data[3]
            if op not in ("violation", "safe", "close"):
                return
            state = self.initialized()
            report = state.setdefault("forward_reports", {}).get(rid)
            if not report:
                await query.message.reply_text("⚠️ OK | هذا البلاغ لم يعد موجوداً في سجل المراجعة.")
                return
            if report.get("status") not in (None, "open"):
                await query.message.reply_text("ℹ️ OK | سبق حسم هذا البلاغ\n👤 صاحب القرار: " + self.account_link(report.get("actor_id"), self.actor_name(report.get("actor_id"), report.get("actor_name")), role=True) + "\n📅 " + (time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(report["decided_at"] + 10800)) if report.get("decided_at") else "غير موثق"), parse_mode="HTML")
                return
            sample = report.get("sample") or {}
            if op == "close":
                report.update(status="closed", actor_id=uid, actor_name=self.actor_name(uid), decided_at=time.time())
                result_text = "❌ تم إغلاق البلاغ دون اعتماد مخالفة."
            else:
                eligible = sorted({int(k) for k,v in self.h.get("known_chats", {}).items()
                                   if v.get("type") in ("group", "supergroup") and self.mode(int(k)) != "OFF"})
                learned = False
                if eligible and sample:
                    reference_cid = eligible[0]
                    reference = {
                        "id": "forward-report:" + rid,
                        "chat_id": reference_cid, "proof": sample.get("source_fingerprint") or rid,
                        "sample": sample, "decided_at": time.time(),
                        "model": None,
                    }
                    if op == "violation":
                        reference["model"] = self.learn_exact(sample, reference_cid, uid, trusted=True)
                    learned = bool(self.learn_context(reference, "violation" if op == "violation" else "safe", uid))
                report.update(status=op, actor_id=uid, actor_name=self.actor_name(uid), decided_at=time.time(), learned=learned)
                result_text = ("✅ تم اعتماد البلاغ كمخالفة وحفظ القرار في المعرفة."
                               if op == "violation" else "🟢 تم اعتماد المحتوى سليماً وإغلاق البلاغ.")
            saved = await self.persist(context.bot, wait_remote=False)
            if not saved:
                report["status"] = "open"
                await query.message.reply_text("⚠️ OK | تعذر حفظ القرار؛ بقي البلاغ مفتوحاً.")
                return
            reporter_id = int(report.get("reporter_id") or 0)
            if reporter_id:
                try:
                    await context.bot.send_message(reporter_id, self.reporter_result(sample, op, reporter_name=report.get("reporter_name")))
                except Exception:
                    pass
            try:
                open_reporter = self.h["InlineKeyboardMarkup"]([[
                    self.h["InlineKeyboardButton"]("👤 فتح حساب المشرف والرد عليه", url=f"tg://user?id={reporter_id}")
                ]]) if reporter_id else None
                await query.edit_message_reply_markup(reply_markup=open_reporter)
            except Exception:
                pass
            await query.message.reply_text(result_text + "\n👤 صاحب القرار: " + html.escape(self.actor_name(uid)), parse_mode="HTML")
            return
        if action == "access":
            await self.console.access_callback(query, context.bot, uid, data)
            return
        if action == "export":
            await self.console.export(query, context.bot, uid)
            return
        if action in ("histbatch", "histbatch_apply"):
            bucket, scope = data[2], int(data[3])
            if bucket not in ("p", "r"):
                return
            key = ("histbatch", uid, bucket, scope)
            if self.h["_release_locked"]():
                return await self.h["_panel_replace"](query, "القفل مفعل؛ لا يمكن تغيير حالة المراجعات.", reply_markup=self.markup([[ ("رجوع", f"protect:cases:{bucket}:0:{scope}") ]]))
            if action == "histbatch":
                candidates = await self.historical_review_cases(context.bot, uid, scope)
                if not candidates:
                    return await self.cases_page(query, context.bot, uid, bucket, 0, scope, "لا توجد حالات تاريخية مؤهلة للإغلاق.")
                self.pending[key] = {"items": candidates, "expires": time.monotonic()+300}
                return await self.h["_panel_replace"](
                    query, f"تأكيد إغلاق إداري لـ{len(candidates)} حالة تاريخية؟\n"
                    "✅ يُثبت قرار المخالفة واسم صاحب الاعتماد في سجل التدقيق.\n"
                    "⚠️ لا يعني حذف الرسائل أو تقييد الحسابات في Telegram.\n"
                    "لن تتكرر هذه الحالات في قائمة التنفيذ، وستبقى سجلاتها وأدلتها.",
                    reply_markup=self.markup([[ ("تأكيد الإغلاق الإداري", f"protect:histbatch_apply:{bucket}:{scope}") ],
                                              [("إلغاء", f"protect:cases:{bucket}:0:{scope}")]]),
                )
            snapshot = self.pending.pop(key, None)
            if not snapshot or snapshot.get("expires", 0) < time.monotonic():
                return await self.cases_page(query, context.bot, uid, bucket, 0, scope, "انتهت مهلة التأكيد.")
            if any(not job.done() for job in self.casebatch_jobs.values()):
                self.pending[key] = snapshot
                return await self.h["_panel_replace"](query, "هناك دفعة قيد التنفيذ؛ لن تتداخل عمليتا حفظ أو تنفيذ.",
                    reply_markup=self.markup([[ ("رجوع", f"protect:cases:{bucket}:0:{scope}") ]]))
            accepted = await self.h["_panel_replace"](query, f"🗃️ بدأ توثيق {len(snapshot['items'])} حالة تاريخية.\n⏳ جاري مطابقة السجل وحفظ قرار الإغلاق الإداري…\nلن تُغلق أي حالة حتى يتأكد الحفظ.", reply_markup=None)
            if not accepted:
                self.pending[key] = snapshot
                return
            task = self.h["_background_task"](
                self.run_historical_disposition(context.bot, uid, key, snapshot["items"], query.message.chat_id, scope),
                service=True)
            self.casebatch_jobs[key] = task
            return
        if action in ("casebatch", "casebatch_apply"):
            bucket, scope = data[2], int(data[3])
            if bucket not in ("p", "r"):
                return
            key = ("casebatch", uid, bucket, scope)
            if action == "casebatch":
                if any(not job.done() for job in self.casebatch_jobs.values()):
                    return await self.h["_panel_replace"](query, "هناك دفعة قيد التنفيذ، راجع رسالة تقدم المعالجة قبل بدء دفعة أخرى.", reply_markup=self.markup([[ ("رجوع للمراجعة", f"protect:cases:{bucket}:0:{scope}") ]]))
                candidates = await self.all_review_cases(context.bot, uid, scope, bucket)
                self.h["logger"].info("security_casebatch_prepare actor=%s bucket=%s scope=%s total=%s", uid, bucket, scope, len(candidates))
                if not candidates:
                    return await self.cases_page(query, context.bot, uid, bucket, 0, scope, "لا توجد حالات معلقة ضمن هذا النطاق.")
                self.pending[key] = {"items": candidates, "expires": time.monotonic()+300}
                return await self.h["_panel_replace"](query, f"🛡️ اعتماد ومعالجة جميع الحالات المعلقة ({len(candidates)})؟\nسيُنفذ الإجراء على الحالات القابلة للتنفيذ، وتبقى الحالات غير المؤكدة للمراجعة الفردية دون اعتماد وهمي.", reply_markup=self.markup([[ ("✅ اعتماد الجميع", f"protect:casebatch_apply:{bucket}:{scope}") ], [("↩️ رجوع", f"protect:cases:{bucket}:0:{scope}")]]))
            snapshot = self.pending.pop(key, None)
            if not snapshot or snapshot.get("expires", 0) < time.monotonic():
                return await self.cases_page(query, context.bot, uid, bucket, 0, scope, "انتهت مهلة التأكيد، افتح اعتماد الدفعة مجدداً.")
            if any(not job.done() for job in self.casebatch_jobs.values()):
                return await self.h["_panel_replace"](query, "لا يمكن تنفيذ دفعتين متداخلتين. تابع نتيجة الدفعة الحالية.", reply_markup=self.markup([[ ("رجوع للمراجعة", f"protect:cases:{bucket}:0:{scope}") ]]))
            # The original snapshot can go stale while the user confirms it.
            # Recheck permissions, source identity and eligibility before queueing.
            current = set(await self.all_review_cases(context.bot, uid, scope, bucket))
            live_items = [row for row in snapshot["items"] if row in current]
            if not live_items:
                return await self.cases_page(query, context.bot, uid, bucket, 0, scope, "تغيرت الحالات؛ لا توجد حالات معلقة متبقية الآن.")
            snapshot["items"] = live_items
            # Acknowledge the Telegram callback *before* any destructive work.
            # Never run 35 network/checkpoint operations in the webhook handler.
            accepted = await self.h["_panel_replace"](
                query, f"بدأ فحص الدفعة ({len(snapshot['items'])} حالة).\nسأعرض تقدم التنفيذ والنتيجة المؤكدة هنا.",
                reply_markup=None,
            )
            if not accepted:
                self.pending[key] = snapshot
                return
            task = self.h["_background_task"](
                self.run_casebatch(context.bot, uid, key, snapshot["items"],
                                   query.message.chat_id, scope), service=True
            )
            self.casebatch_jobs[key] = task
            self.h["logger"].info("security_casebatch_start total=%s", len(snapshot["items"]))
            return
        if action == "batch" or (action in ("knowledge", "rules") and len(data)>2 and data[2] == "approve_all"):
            await self.h["_panel_replace"](query, "مراجعة المحتوى تتم لكل حالة مرة واحدة من قائمة المراجعات.",
                                          reply_markup=await self.navigation(context.bot, uid))
            return
        if action in ("knowledge", "entry", "rules", "rule", "settingshub"):
            if action in ("entry", "rule") and len(data) > 3 and data[3] == "approve":
                data = [*data[:3], "view", *data[4:]]
            if await self.console.central_scope(context.bot, uid) != self.console.groups() and not self.h["_is_bot_owner"](uid):
                return
        iid_position = {"ack": 2, "open": 2, "decision": 2, "resume": 2, "correct": 2, "ca": 2, "case": 2, "view": 3, "log_decide": 3, "ld": 2, "dv": 2, "dd": 2}
        if action in iid_position:
            item = await self.records.incident(context.bot, data[iid_position[action]])
            if not item:
                if action in ("decision", "resume"):
                    await query.message.reply_text("الحالة غير متاحة؛ لم يُتخذ إجراء.")
                return
            allowed = (await self.pending_scope(context.bot, uid, self.review_action_plan(item,uid)["capability"] if not item.get("corrected_decision") else "execute")
                       if incident_pending(item) or action == "resume" or item.get("outcome_saved") is False
                       else await self.console.allowed(context.bot, uid, "details"))
            if item["chat_id"] not in allowed:
                if action in ("decision", "resume"):
                    self.trace("decision_callback", item["chat_id"], item["message_id"], result="scope_denied", actor=uid)
                    await query.message.reply_text("لا تملك صلاحية اتخاذ القرار لهذه الحالة.")
                return
        if action in ("groups", "cases", "case", "ca", "restricted", "reporthub", "settingshub"):
            await self.dashboard_callback(query, context, uid, data)
            return
        if action in ("daily_pending", "log"):
            scope = int(data[2]) if action == "log" else 0
            page = int(data[3]) if action == "log" and len(data)>3 else int(data[2]) if action == "daily_pending" and len(data)>2 else 0
            await self.cases_page(query, context.bot, uid, "p", page, scope)
            return
        if action in ("daily_settings","daily_pending","daily_toggle","dv","dd"):
            if not central or not await self.h["daily_reports"].eligible(context.bot,uid):
                return
            if action == "daily_pending":
                text,markup = self.daily_pending_page(int(data[2]) if len(data)>2 else 0)
            elif action == "daily_toggle":
                ok = await self.daily_toggle(context.bot,uid,data[2])
                text,markup = self.daily_settings_page(uid)
                text += "\n" + ("تم حفظ الإعداد." if ok else "لم يتأكد حفظ الإعداد.")
            elif action == "daily_settings":
                text,markup = self.daily_settings_page(uid)
            else:
                incident = (self.state() or {}).get("incidents",{}).get(data[2])
                if not incident:
                    return
                if action == "dv" and len(data)==4:
                    return await self._callback(query,context,uid,["protect","view",str(incident["chat_id"]),data[2],data[3],"daily"])
                if action == "dd" and len(data)==6 and data[4] in ("v","s"):
                    return await self._callback(query,context,uid,["protect","log_decide",str(incident["chat_id"]),data[2],data[3],"violation" if data[4]=="v" else "safe",data[5],"daily"])
                return
            await self.h["_panel_replace"](query,text,reply_markup=markup)
            return
        if action in (
            "central", "central_groups", "central_status", "bulk_prompt",
            "bulk_apply", "central_off", "central_off_confirm", "central_exclude", "central_default",
            "central_cross_confirm", "central_cross_apply",
        ):
            if not self.h["_is_bot_owner"](uid):
                if action == "central" and central:
                    await self.h["_panel_replace"](query,
                        "التحكم الجماعي بالحماية\nعمليات التعميم والإيقاف والاستثناء مقصورة على مالك البوت وفق الصلاحيات الحالية.\n"
                        "يمكنك متابعة الحالات والتقارير ضمن نطاق تفويضك.",
                        reply_markup=self.markup([[("رجوع إلى الحماية", "protect:home")],
                                                 [("التقارير والإحصائيات", "protect:reporthub")]]))
                    return
                await query.answer("\u063a\u064a\u0631 \u0645\u0635\u0631\u062d \u0644\u0643", show_alert=True)
                return
            if action in ("central", "central_groups", "central_status"):
                page = max(0, int(data[2]) if len(data) > 2 else 0)
                await self.central_page(query, context.bot, action, page)
                return
            if action == "bulk_prompt" and len(data) == 3 and data[2] == "ENFORCE":
                report = await self.central_group_capabilities(context.bot, refresh=True)
                excluded = set((self.state() or {}).get("central_excluded", ()))
                flag = "monitor" if data[2] == "MONITOR" else "enforce"
                eligible = sum(1 for item in report if not item["excluded"] and item.get(flag))
                skipped = len(report) - eligible
                mode_name = "\u0627\u0644\u0645\u0631\u0627\u0642\u0628\u0629" if data[2] == "MONITOR" else "\u0627\u0644\u062d\u0645\u0627\u064a\u0629 \u0627\u0644\u0641\u0639\u0644\u064a\u0629"
                text = (
                    f"\u062a\u0623\u0643\u064a\u062f \u062a\u0639\u0645\u064a\u0645 {mode_name}\n"
                    f"\u0645\u062c\u0645\u0648\u0639\u0627\u062a \u0645\u0624\u0647\u0644\u0629: {eligible}\n"
                    f"\u0633\u062a\u0628\u0642\u0649 \u062f\u0648\u0646 \u062a\u063a\u064a\u064a\u0631: {skipped}\n"
                    "\u0644\u0646 \u064a\u062a\u0645 \u062a\u062c\u0627\u0648\u0632 \u0627\u0644\u0645\u062c\u0645\u0648\u0639\u0627\u062a \u0627\u0644\u0645\u0633\u062a\u062b\u0646\u0627\u0629 \u0623\u0648 \u0646\u0642\u0635 \u0627\u0644\u0635\u0644\u0627\u062d\u064a\u0627\u062a."
                )
                keyboard = self.markup([
                    [("\u062a\u0623\u0643\u064a\u062f \u0627\u0644\u062a\u0637\u0628\u064a\u0642", f"protect:bulk_apply:{data[2]}")],
                    [("\u0625\u0644\u063a\u0627\u0621", "protect:central:0")],
                ])
                await self.h["_panel_replace"](query, text, reply_markup=keyboard)
                return
            if action == "bulk_apply" and len(data) == 3 and data[2] == "ENFORCE":
                result = await self.apply_bulk_mode(context.bot, data[2])
                label = "الحماية"
                if result.get("ok"):
                    active = self.active_group_ids()
                    text = (
                        "🛡️ نتيجة تفعيل الحماية\n━━━━━━━━━━━━\n"
                        f"🟢 جاهزة حسب آخر تحقق: {len(active)}\n"
                        f"💾 تم اعتماد إعدادات: {result.get('changed', 0)} مجموعة\n"
                        f"⚠️ تعذر تفعيل/استثنيت: {result.get('skipped', 0)} مجموعة\n"
                        "🔎 الجاهزية لا تعني نجاح حذف رسالة؛ النتيجة الفعلية تظهر في سجل الرصد.\n"
                        "المجموعات المتعثرة تظهر في صفحة حالة التفعيل والصلاحيات."
                    )
                else:
                    text = (
                        "❌ لم يبدأ التفعيل الجماعي. "
                        + ("لا توجد أي مجموعة بصلاحيات مؤكدة حالياً."
                           if result.get("reason") == "no_group_with_verified_permissions"
                           else "المجموعات المتاحة مستثناة أو تغيرت صلاحياتها."
                           if result.get("reason") == "all_groups_excluded_or_unavailable"
                           else "لم يتأكد حفظ التغييرات أو أُلغيت العملية.")
                    )
                await self.h["_panel_replace"](query, text, reply_markup=self.central_keyboard())
                return
            if action == "central_off_confirm":
                await self.h["_panel_replace"](
                    query, "🔴 تأكيد تعطيل الحماية في جميع المجموعات\n"
                           "سيوقف الرصد والإجراءات الآلية حتى تعيد تفعيلها.",
                    reply_markup=self.markup([
                        [("🔴 تأكيد التعطيل", "protect:central_off")],
                        [("↩️ إلغاء", "protect:central:0")],
                    ]),
                )
                return
            if action == "central_off":
                result = await self.stop_all(context.bot)
                text = (
                    "\u062a\u0645 \u0625\u064a\u0642\u0627\u0641 \u0627\u0644\u062d\u0645\u0627\u064a\u0629 \u0641\u0648\u0631\u064b\u0627; \u0644\u0645 \u062a\u064f\u0631\u0641\u0639 \u0627\u0644\u0642\u064a\u0648\u062f \u0627\u0644\u0633\u0627\u0628\u0642\u0629."
                    if result["ok"] else
                    "\u0623\u0648\u0642\u0641\u062a \u0627\u0644\u0625\u062c\u0631\u0627\u0621\u0627\u062a \u0641\u0648\u0631\u064b\u0627\u060c \u0644\u0643\u0646 \u062a\u0639\u0630\u0631 \u062a\u0623\u0643\u064a\u062f \u0627\u0644\u062d\u0641\u0638 \u0627\u0644\u0628\u0639\u064a\u062f."
                )
                await self.h["_panel_replace"](query, text, reply_markup=self.central_keyboard())
                return
            if action == "central_exclude" and len(data) == 4:
                cid, page = int(data[2]), int(data[3])
                state = self.initialized()
                excluded = set(state.setdefault("central_excluded", []))
                cross_excluded = set(state.setdefault("cross_group_excluded", []))
                key = str(cid)
                was_excluded = key in excluded or key in cross_excluded
                if was_excluded:
                    excluded.discard(key)
                    cross_excluded.discard(key)
                else:
                    excluded.add(key)
                    cross_excluded.add(key)
                previous = list(state.get("central_excluded", []))
                previous_cross = list(state.get("cross_group_excluded", []))
                state["central_excluded"] = sorted(excluded)
                state["cross_group_excluded"] = sorted(cross_excluded)
                ok = await self.persist(context.bot)
                if not ok:
                    state["central_excluded"] = previous
                    state["cross_group_excluded"] = previous_cross
                    self.h["save_state"](sync=True)
                self.central_status_cache = None
                await self.central_page(query, context.bot, "central_groups", page)
                return
            if action == "central_default":
                state = self.initialized()
                defaults = state.setdefault("defaults", {"monitor_new_groups": True})
                previous = defaults.get("monitor_new_groups", True)
                defaults["monitor_new_groups"] = not previous
                ok = await self.persist(context.bot)
                if not ok:
                    defaults["monitor_new_groups"] = previous
                    self.h["save_state"](sync=True)
                await self.central_page(query, context.bot, "central")
                return
            if action == "central_cross_confirm":
                current = (self.state() or {}).get("cross_group_cleanup_enabled") is True
                target = not current
                text = ("تفعيل التنظيف الرجعي لنفس الحساب في جميع المجموعات ذات الحماية الفعلية، "
                        "باستثناء المجموعات المستثناة صراحة. يتم الحذف للمحتوى المطابق المؤكد فقط "
                        "من الرسائل التي استقبلها البوت وما زال مصدرها متاحاً."
                        if target else "هل تريد إيقاف التنظيف الرجعي بين المجموعات؟")
                keyboard = self.markup([[("\u062a\u0623\u0643\u064a\u062f", f"protect:central_cross_apply:{int(target)}")], [("\u0625\u0644\u063a\u0627\u0621", "protect:central:0")]])
                await self.h["_panel_replace"](query, text, reply_markup=keyboard)
                return
            if action == "central_cross_apply" and len(data) == 3 and data[2] in ("0", "1"):
                state = self.initialized()
                previous = state.get("cross_group_cleanup_enabled", False)
                state["cross_group_cleanup_enabled"] = data[2] == "1"
                ok = await self.persist(context.bot)
                if not ok:
                    state["cross_group_cleanup_enabled"] = previous
                    self.h["save_state"](sync=True)
                await self.central_page(query, context.bot, "central")
                return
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
            text, _ = self.review_message([incident["id"]])
            keyboard = await self.review_controls_for(context.bot,uid,incident)
            await query.edit_message_text(text=text, reply_markup=keyboard, parse_mode="HTML",
                                          disable_web_page_preview=True)
            return
        if action == "ack":
            incident = (self.state() or {}).get("incidents", {}).get(data[2])
            if (
                not incident
                or len(data) != 4
                or not self.review_result_ready(incident)
                or data[3] != incident["proof"][:10]
            ):
                return
            if not await self.authorized(context.bot, uid, incident["chat_id"], group_only=True):
                return
            record = incident.get("notices", {}).get(str(uid))
            if (
                record
                and record["message_id"] == query.message.message_id
            ):
                try:
                    await context.bot.delete_message(chat_id=uid, message_id=record["message_id"])
                except Exception as exc:
                    if not (exc.__class__.__name__ == "BadRequest" and "message to delete not found" in str(exc).lower()):
                        return
                incident["notices"].pop(str(uid), None)
                for event in (self.state() or {}).get("events", ()):
                    if event.get("incident_id") == incident["id"]:
                        event.setdefault("notice_attempts", {})[str(uid)] = "acknowledged"
                # Card acknowledgement only closes this UI message; the incident
                # audit and learned knowledge remain durable and untouched.
                self.h["save_state"](sync=True)
            return
        if action in ("decision", "resume"):
            old_item = (self.state() or {}).get("incidents",{}).get(data[2]) if len(data)>=3 else None
            if old_item and incident_pending(old_item) and len(data)==(5 if action=="decision" else 4):
                old_decision = data[3] if action=="decision" else old_item.get("decision")
                if old_decision in ("safe","violation"):
                    return await self.review_action_callback(query,context.bot,uid,["protect","reviewact",data[2],"s" if old_decision=="safe" else "v",data[-1]])
            incident = (
                self.state().get("incidents", {}).get(data[2]) if self.state() else None
            )
            expected_length = 5 if action == "decision" else 4
            if not incident or len(data) != expected_length or data[-1] != incident["proof"][:10]:
                await query.message.reply_text(
                    "الطلب غير متاح أو تغير محتواه؛ لم يُتخذ إجراء."
                )
                return
            if not await self.authorized(
                context.bot, uid, incident["chat_id"], group_only=True, capability="decide"
            ):
                await query.message.reply_text("لم تعد مخولًا بمراجعة هذه المجموعة.")
                return
            self.remember_actor(query.from_user, incident["chat_id"])
            if data[-1] != incident["proof"][:10]:
                await query.message.reply_text(
                    "تغير محتوى الرسالة؛ راجع البطاقة المحدثة قبل اتخاذ قرار."
                )
                return
            decision = data[3] if action == "decision" else incident.get("decision")
            if decision not in ("safe", "violation"):
                return
            if self.mode(incident["chat_id"]) == "OFF" and not incident.get("decision") and not incident.get("context_resolved_by"):
                await query.message.reply_text(
                    "الحماية متوقفة؛ لم ينفذ إجراء أو تعلم جديد."
                )
                return
            # Record this private card as well when opened from the group log.
            incident.setdefault("notices", {}).setdefault(
                str(uid),
                {"message_id": query.message.message_id, "ids": [incident["id"]]},
            )
            if action == "resume" or incident.get("decision") or incident.get("context_resolved_by"):
                # Legacy buttons and late supervisors only read the final record.
                async with self.decision_locks.setdefault(incident["id"], asyncio.Lock()):
                    fresh = False
            else:
                incident["moderator_review"] = True
                fresh = await self.decide(context.bot, incident, decision, uid)
                self.trace("decision_callback", incident["chat_id"], incident["message_id"], result="accepted" if fresh else "not_committed", actor=uid)
                if not fresh and not self.review_result_ready(incident):
                    await query.message.reply_text("⚠️ OK | لم يتأكد اعتماد القرار؛ الحالة باقية للمراجعة.")
            incident = (self.state() or {}).get("incidents", {}).get(incident["id"])
            if not incident or not await self.authorized(context.bot, uid, incident["chat_id"], group_only=True):
                return
            if self.review_result_ready(incident):
                text, keyboard = self.execution_notice_html(incident, fresh=fresh), self.review_controls(incident)
            else:
                text, keyboard = self.review_message([incident["id"]])
                if not fresh and incident.get("decision"):
                    text = self.execution_notice_html(incident, fresh=False)
            keyboard = await self.review_controls_for(context.bot,uid,incident)
            previous_result = incident.setdefault("notices", {}).setdefault(
                str(uid), {"message_id": query.message.message_id, "ids": [incident["id"]]})
            target_id = previous_result.get("message_id", query.message.message_id)
            try:
                if target_id != query.message.message_id:
                    await context.bot.edit_message_text(chat_id=uid, message_id=target_id, text=text,
                        reply_markup=keyboard, parse_mode="HTML", disable_web_page_preview=True)
                else:
                    await query.edit_message_text(text=text, reply_markup=keyboard, parse_mode="HTML",
                                                  disable_web_page_preview=True)
                message_id = target_id
            except Exception as exc:
                if exc.__class__.__name__ == "BadRequest" and "message is not modified" in str(exc).lower():
                    message_id = target_id
                elif exc.__class__.__name__ == "BadRequest" and "message to edit not found" in str(exc).lower():
                    if previous_result.get("result_send_uncertain"):
                        return
                    previous_result["result_send_uncertain"] = True
                    if not self.h["save_state"](sync=True):
                        previous_result.pop("result_send_uncertain", None)
                        return
                    try:
                        sent = await query.message.reply_text(text, reply_markup=keyboard, parse_mode="HTML",
                                                              disable_web_page_preview=True)
                        message_id = sent.message_id
                    except Exception as send_error:
                        self.trace("review_result_ui", incident["chat_id"], result="unconfirmed", error=api_failure(send_error))
                        return
                else:
                    self.trace("review_result_ui", incident["chat_id"], result="not_updated", error=api_failure(exc))
                    return
            incident.setdefault("notices", {})[str(uid)] = {"message_id": message_id, "ids": [incident["id"]], "result": True}
            self.h["save_state"](sync=True)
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
        if action == "cross_master":
            # Legacy callback is retained only as a route to the new confirmation UI.
            if self.h["_is_bot_owner"](uid):
                await self.central_page(query, context.bot, "central")
            return
        if action == "stop":
            if not self.h["_is_bot_owner"](uid):
                return
            result = await self.stop_all(context.bot)
            text = (
                "\u062a\u0645 \u0625\u064a\u0642\u0627\u0641 \u0627\u0644\u062d\u0645\u0627\u064a\u0629 \u0641\u0648\u0631\u064b\u0627; \u0627\u0644\u0642\u064a\u0648\u062f \u0627\u0644\u0633\u0627\u0628\u0642\u0629 \u0628\u0627\u0642\u064a\u0629. "
                + ("\u062a\u0645 \u062a\u0623\u0643\u064a\u062f \u0627\u0644\u062d\u0641\u0638 \u0627\u0644\u0628\u0639\u064a\u062f." if result["ok"] else "\u062a\u0639\u0630\u0631 \u062a\u0623\u0643\u064a\u062f \u0627\u0644\u062d\u0641\u0638 \u0627\u0644\u0628\u0639\u064a\u062f.")
            )
            await self.h["_panel_replace"](
                query, text, reply_markup=self.central_keyboard()
            )
            return
        if action == "home":
            owner = self.h["_is_bot_owner"](uid)
            allowed = await self.scoped_groups(context.bot, uid)
            if owner:
                allowed = [
                    cid
                    for cid, chat in self.h["known_chats"].items()
                    if chat.get("type") in ("group", "supergroup")
                ]
            if allowed or owner:
                await self.h["_panel_replace"](
                    query,
                    adaptive.TITLE,
                    reply_markup=await self.navigation(context.bot, uid),
                )
            return
        if action == "ld":
            if len(data) != 6 or data[4] not in ("v", "s"):
                return
            incident = (self.state() or {}).get("incidents", {}).get(data[2])
            if not incident:
                return
            return await self._callback(query, context, uid, [
                "protect", "log_decide", str(incident["chat_id"]), data[2],
                data[3], "violation" if data[4] == "v" else "safe", data[5]])
        cid = int(data[2])
        if not await self.authorized(context.bot, uid, cid):
            return
        if action == "group" and len(data)>3:
            self.ui_group_pages[(uid, cid)] = max(0, int(data[3]))
            self.ui_group_pages.move_to_end((uid, cid))
            while len(self.ui_group_pages)>512:
                self.ui_group_pages.popitem(last=False)
        if action == "cross_group":
            if not central or len(data) != 3:
                return
            state = self.initialized()
            group = state["groups"].setdefault(
                str(cid), {"mode": "OFF", "monitor_reviewed": False}
            )
            previous = group.get("cross_group_cleanup", True)
            group["cross_group_cleanup"] = not previous
            ok = await self.persist(context.bot)
            if not ok:
                group["cross_group_cleanup"] = previous
                self.h["save_state"](sync=True)
            await self._callback(
                query, context, uid, ["protect", "settings", str(cid)],
                notice="حُفظ إعداد التنظيف الجماعي." if ok
                else "تعذر تأكيد الحفظ؛ بقي الإعداد السابق.",
            )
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
        if action == "member_reports":
            if (
                len(data) != 4
                or data[3] not in ("on", "off")
                or self.h["known_chats"].get(cid, {}).get("type") not in ("group", "supergroup")
                or not await self.authorized(context.bot, uid, cid, group_only=True)
            ):
                return
            async with self.central_lock:
                group = self.initialized()["groups"].setdefault(
                    str(cid), {"mode": "OFF", "monitor_reviewed": False}
                )
                desired = data[3] == "on"
                group["member_reports"] = desired
                ok = await self.persist(context.bot)
                if not ok:
                    # Failed enable stays closed; failed disable stays closed locally too.
                    group["member_reports"] = False
                    self.h["save_state"](sync=True)
            await self._callback(
                query, context, uid, ["protect", "settings", str(cid)],
                notice="حُفظ إعداد بلاغات الأعضاء." if ok else "⚠️ لم يتأكد الحفظ؛ بلاغات الأعضاء متوقفة محلياً.",
            )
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
            await self._callback(
                query, context, uid, ["protect", "settings", str(cid)],
                notice="حُفظ إعداد تنظيف إشعارات النظام." if ok else "تعذر تأكيد حفظ التغيير؛ بقي الإعداد السابق.",
            )
            return
        if action == "mode":
            mode = data[3]
            if mode not in ("OFF", "MONITOR", "ENFORCE"):
                return
            if (
                mode != "OFF"
                and (self.state() or {}).get("emergency_stop") is True
            ):
                return
            verified_permissions = False
            if mode == "ENFORCE":
                report = await self.central_group_capabilities(context.bot, refresh=True)
                verified_permissions = any(
                    item["cid"] == cid and not item["excluded"] and item["enforce"]
                    for item in report
                )
                if not verified_permissions:
                    await self.h["_panel_replace"](
                        query,
                        "⚠️ تعذر تفعيل حماية هذه المجموعة.\n"
                        "تأكد أن البوت مشرف ولديه صلاحيات حذف الرسائل وتقييد الأعضاء، ثم حاول مجدداً.",
                        reply_markup=self.markup([[("↩️ رجوع للمجموعة", f"protect:group:{cid}")]]),
                    )
                    return
            if not await self.central(context.bot, uid):
                return
            state = self.initialized()
            self.generation += 1
            operation_generation = self.generation
            group = state["groups"].setdefault(str(cid), {"mode": "OFF"})
            group["mode"] = mode
            if mode == "MONITOR":
                group["monitor_reviewed"] = False
                self.knowledge(create=True)
            if mode != "OFF":
                state["enabled"] = True
            self.armed.discard(cid)
            # Do not arm destructive actions before durable settings commit.
            ok = await self.persist(context.bot)
            may_arm = ok and mode == "ENFORCE" and verified_permissions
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
            notice = (
                "✅ تم تفعيل الحماية والتحقق من الصلاحيات."
                if ok and mode == "ENFORCE" and cid in self.active_group_ids()
                else "🔴 تم تعطيل الحماية."
                if ok and mode == "OFF"
                else "⚠️ الإعداد محفوظ، لكن الحماية ليست قيد التنفيذ."
                if ok else "❌ تعذر تأكيد حفظ التغيير."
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
            notice = "تم اعتماد مراجعة المراقبة." if ok else "لم يتأكد حفظ المراجعة."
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
            await self._callback(query, context, uid, ["protect", "accounts", str(cid), data[4] if len(data)>4 else "0"], notice=(
                "🛡️ OK | استعادة صلاحيات\nتم رفع قيد البوت وحفظ الصلاحيات المستعادة."
                if ok
                else "⚠️ OK | إجراء غير مكتمل\nلم يُؤكد رفع القيود؛ راجع الصلاحيات والسجل دون تكرار آلي."
            ))
            return
        elif action == "help":
            await self.h["_panel_replace"](
                query, adaptive.TITLE + "\nشرح إعدادات الحماية\n"
                "الحماية متوقفة: لا رصد أو تعلم أو تنفيذ جديد.\n"
                "المراقبة مفعلة: رصد ومراجعة دون عقوبة تلقائية؛ قرار المشرف بالخاص أو /x يسمح بالمعالجة اليدوية.\n"
                "الحماية نشطة: تنفيذ صامت للمطابقة المؤكدة ومراجعة بقية الحالات.\n"
                "رد على الأصل بـ /x: حذف الأصل ورد المشرف وتقييد الإرسال وحفظ التعلم؛ النجاح في السجل فقط.\n"
                "التحويل بالخاص خارج جلسة النشر يتطلب مصدرًا موثوقًا؛ إن تعذر الربط استخدم /x.\n"
                "الإيقاف الفوري يمنع الإجراءات الجديدة ولا يرفع القيود السابقة. عند بدء التشغيل يستعاد التفعيل المحفوظ بعد التحقق من الصلاحيات والاستثناءات.\n"
                "البطاقات خاصة بمشرفي المجموعة؛ أول قرار يغلقها. زر حسنا يغلق نسختك فقط.\n"
                "التحليل يستخدم مؤشرات سياقية وقراءة النصوص في الوسائط، وفحص الصور الجديدة عند تفعيل خدمة التحليل. الإيحاء والتشابه قد يطلبان مراجعة؛ لا تُفتح الروابط.\n"
                "الحفظ المحلي ليس تأكيدًا للحفظ البعيد؛ راجع سجل النسخ الخاصة.",
                reply_markup=self.markup([[("↩️ رجوع إلى إعدادات المجموعة", f"protect:group:{cid}")]]),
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
            import resource
            lines = [
                adaptive.TITLE,
                f"ذروة ذاكرة العملية: {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:.1f} MiB (Linux)",
                f"طوابير التحليل: {self.queue.qsize()} / {self.queue.maxsize} | الوسائط: {self.media_queue.qsize()} / {self.media_queue.maxsize} | الذكاء: {self.free_ai_queue.qsize()} / {self.free_ai_queue.maxsize}",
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
                reply_markup=self.markup([[("↩️ رجوع إلى إعدادات المجموعة", f"protect:group:{cid}")]]),
            )
            return
        elif action in ("view", "log_decide"):
            incident = (self.state() or {}).get("incidents", {}).get(data[3])
            if not incident or incident["chat_id"] != cid:
                return
            daily_origin = data[-1] == "daily"
            if not await self.authorized(context.bot, uid, cid, group_only=True):
                if daily_origin:
                    await self.h["_panel_replace"](query,"هذه الحالة تتطلب صلاحية مشرف في مجموعتها.",
                        reply_markup=self.markup([[("↩️ رجوع إلى نفس الصفحة",f"protect:daily_pending:{data[4]}")]]))
                return
            page = max(0, int(data[4])) if len(data) > 4 else 0
            if action == "log_decide":
                if (len(data) != (8 if daily_origin else 7) or data[5] not in ("safe", "violation")
                        or data[6] != incident["proof"][:10] or self.mode(cid) == "OFF"):
                    return
                return await self.review_action_callback(query,context.bot,uid,["protect","reviewact",incident["id"],"s" if data[5]=="safe" else "v",data[6]])
            text, keyboard = self.review_message([incident["id"]])
            attempts = next((e.get("notice_attempts", {}) for e in reversed((self.state() or {}).get("events", []))
                             if e.get("incident_id") == incident["id"]), {})
            if not incident.get("decision"):
                text += ("\nإشعار المشرف: قبله تيليجرام." if "sent" in attempts.values()
                         else "\nإشعار المشرف: لم يتأكد التسليم.")
            rows = []
            if incident.get("proof"):
                plan = self.review_action_plan(incident,uid)
                if await self.authorized(context.bot,uid,cid,group_only=True,capability=plan["capability"]) and (actions := self.review_action_buttons(incident,uid)):
                    rows.append(actions)
                if cid in await self.console.allowed(context.bot,uid,"details") and (files := self.case_file_buttons(incident)):
                    rows.append(files)
            rows.append([("↩️ رجوع إلى نفس الصفحة", f"protect:daily_pending:{page}" if daily_origin else f"protect:log:{cid}:{page}")])
            await self.h["_panel_replace"](query, text, reply_markup=self.markup(rows), parse_mode="HTML")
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
                    "الحسابات التي قيّدها البوت. اختر العضو لطلب رفع قيده."
                )
                for record in entries[page * 10 : page * 10 + 10]:
                    name = await self.member_name(context.bot, cid, record["user_id"])
                    rows.append(
                        [
                            (
                                f"رفع قيد {name}",
                                f"protect:restore:{cid}:{record['user_id']}:{page}",
                            )
                        ]
                    )
            else:
                can_review = not central or await self.authorized(context.bot, uid, cid, group_only=True)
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
                    incident = state.get("incidents", {}).get(iid)
                    if incident:
                        rows.append([(f"عرض الرسالة {index}", f"protect:view:{cid}:{iid}:{page}")])
                        if central:
                            previous = incident.get("corrected_decision") or incident.get("decision")
                            if previous == "violation":
                                rows[-1].append(("تصحيح إلى سليمة", f"protect:correct:{iid}:safe"))
                            elif previous == "safe":
                                rows[-1].append(("تصحيح إلى مخالفة", f"protect:correct:{iid}:violation"))
                            elif not can_review:
                                # Preserve the existing central-only route for a manager
                                # who may not be a moderator in the source group.
                                rows.append([
                                    ("اعتماد المخالفة", f"protect:correct:{iid}:violation"),
                                    ("محتوى سليم", f"protect:correct:{iid}:safe"),
                                ])
            nav = []
            if page:
                nav.append(("◀️ السابق", f"protect:{action}:{cid}:{page - 1}"))
            if (page + 1) * 10 < len(entries):
                nav.append(("التالي ▶️", f"protect:{action}:{cid}:{page + 1}"))
            if nav:
                rows.append(nav)
            rows.append([("↩️ رجوع إلى إعدادات المجموعة", f"protect:group:{cid}")])
            await self.h["_panel_replace"](
                query,
                "\n".join(lines) + ("" if entries else "\nلا سجلات"),
                reply_markup=self.markup(rows),
            )
            return
        elif action not in ("group", "settings"):
            return
        mode = self.mode(cid)
        if action == "settings":
            group = (self.state() or {}).get("groups", {}).get(str(cid), {})
            rows = []
            if await self.authorized(context.bot, uid, cid, group_only=True):
                reports = group.get("member_reports") is True
                rows.append([("بلاغات الأعضاء: " + ("مسموحة" if reports else "المشرفون فقط"), f"protect:member_reports:{cid}:{'off' if reports else 'on'}")])
            rows.append([("حذف رسائل النظام: " + ("مفعّل" if self.cleanup_enabled(cid) else "متوقف"), f"protect:cleanup:{cid}")])
            if central:
                rows.append([("التنظيف الرجعي في هذه المجموعة: " + ("مسموح" if group.get("cross_group_cleanup", True) else "مستثناة"), f"protect:cross_group:{cid}")])
                rows.append([("قياسات أداء الحماية", f"protect:metrics:{cid}")])
                if self.mode(cid) == "MONITOR":
                    rows.append([("تأكيد مراجعة وضع المراقبة", f"protect:review:{cid}")])
            rows.append([("شرح إعدادات الحماية", f"protect:help:{cid}")])
            rows.append([("↩️ رجوع إلى المجموعة", f"protect:group:{cid}")])
            title = f"إعدادات {self.group_title(cid)}"
        else:
            rows = []
            stopped = (self.state() or {}).get("emergency_stop") is True
            if central and not stopped:
                saved_mode = (self.state() or {}).get("groups", {}).get(str(cid), {}).get("mode")
                if saved_mode != "ENFORCE" or cid not in self.active_group_ids():
                    rows.append([("🟢 تفعيل الحماية", f"protect:mode:{cid}:ENFORCE")])
                if saved_mode != "OFF":
                    rows.append([("🔴 تعطيل الحماية", f"protect:mode:{cid}:OFF")])
            rows.extend([
                [("مراجعة المحتوى", f"protect:cases:p:0:{cid}"), ("المعالجة", f"protect:cases:h:0:{cid}")],
                [("🔓 المقيدون ورفع القيود", f"protect:accounts:{cid}")],
                [("📊 تقارير النشر للمجموعة", f"report:admin:{cid}:0")],
                [("⚙️ إعدادات المجموعة", f"protect:settings:{cid}")],
                [("↩️ رجوع إلى المجموعات", f"protect:groups:{self.ui_group_pages.get((uid, cid), 0)}")],
            ])
            explanation = {
                "OFF": "لا رصد أو إجراءات جديدة.",
                "MONITOR": "رصد وإشعار المشرفين فقط؛ القرار اليدوي متاح.",
                "ENFORCE": "حذف وتقييد للمخالفات المؤكدة؛ ومراجعة الحالات غير المؤكدة.",
            }
            saved_mode = (self.state() or {}).get("groups", {}).get(str(cid), {}).get("mode", "OFF")
            if cid in self.active_group_ids():
                status_text = "🟢 الحماية تعمل"
            elif saved_mode == "OFF":
                status_text = "🔴 الحماية معطلة"
            else:
                status_text = "⚠️ الحماية لا تنفذ حالياً؛ افحص صلاحيات البوت أو استعادة التفعيل"
            title = f"🛡️ OK | {self.group_title(cid)}\n{status_text}"
            if stopped:
                title += "\nالإيقاف العام مفعّل. يستأنف المالك العمل من إعدادات جميع المجموعات."
        await self.h["_panel_replace"](
            query, title + (f"\n\n{notice}" if notice else ""),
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
            "سُجل المثال محليًا دون عقوبة على مصدر غير مثبت؛ الحفظ البعيد ينتظر تأكيد النسخ."
            if ok and key and learned
            else "لم يتأكد حفظ التعلم؛ راجع الإدارة."
        )

    async def rule_control(self, query, context, uid, data, *, notice=""):
        if not await self.central(context.bot, uid):
            return
        if not self.h["_is_bot_owner"](uid) and await self.console.central_scope(context.bot, uid) != self.console.groups():
            return
        state = self.initialized()
        if data[1] == "rule":
            key, action = data[2:4]
            origin = data[5] if len(data) > 5 else "0"
            knowledge_origin = origin.startswith("k")
            back_page = max(0, int(origin[1:] if knowledge_origin else origin))
            back = f"protect:{'knowledge' if knowledge_origin else 'rules'}:{back_page}"
            body_page = max(0, int(data[4])) if len(data) > 4 else 0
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
                rows = []
                if model.get("enabled"):
                    rows.append([("إيقاف رصد المخالفة", f"protect:rule:{key}:disable:{page}:{origin}")])
                if model.get("history"):
                    rows.append([("إلغاء آخر تعديل", f"protect:rule:{key}:undo:{page}:{origin}")])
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
                    rows.append([("◀️ السابق", f"protect:rule:{key}:view:{page - 1}:{origin}")])
                if (page + 1) * 2500 < len(text):
                    rows.append([("التالي ▶️", f"protect:rule:{key}:view:{page + 1}:{origin}")])
                rows.append([("↩️ رجوع إلى الصفحة السابقة", back)])
                await self.h["_panel_replace"](
                    query,
                    f"مخالفة مشتركة\nالحالة: {human(model.get('status'))}\n<pre>{html.escape(text[page * 2500 : page * 2500 + 2500])}</pre>\nالمعتمد: {html.escape(self.actor_name(model['approved_by'])) if model.get('approved_by') else 'لم تعتمد بعد'}\n{html.escape(audit)}\nالمقيدون بسببها: {len(affected)}." + (f"\n\n{html.escape(notice)}" if notice else ""),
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
            await self.rule_control(
                query, context, uid, ["protect", "rule", key, "view", str(body_page), origin],
                notice="حُفظ قرار القاعدة المشتركة." if ok else "لم يتأكد حفظ القرار؛ القاعدة متوقفة احتياطياً.",
            )
            return
        confirmed_keys = {entry.get("model") for entry in self.knowledge().get("entries", {}).values()
                          if entry.get("polarity") == "violation" and entry.get("enabled") is True and entry.get("actor_id")}
        corrected_keys = {entry.get("model") for entry in self.knowledge().get("entries", {}).values()
                          if entry.get("polarity") == "safe" and entry.get("enabled") is True}
        candidates = [(key, model) for key, model in state["models"].items()
                      if model.get("enabled") is True and not model.get("blocked_learning") and key not in corrected_keys
                      and (model.get("human_confirmed_exact") is True or key in confirmed_keys)
                      and not (model.get("scope") == "global" and model.get("status") == "approved")]
        if len(data)>2 and data[2] == "approve_all":
            return await self.console.batch_prompt(query, context.bot, uid, "rules", int(data[3]) if len(data)>3 else 0)
        models = list(state["models"].items())
        page = int(data[2]) if data[1] == "rules" and len(data) > 2 else 0
        page = max(0, min(page, max(0, (len(models) - 1) // 10)))
        rows, lines = [], []
        for key, model in models[page * 10 : page * 10 + 10]:
            status = model.get("status", "legacy_review_required")
            lines.append(
                f"مخالفة {page * 10 + len(lines) + 1} · {human(status)} · بلاغات {len(model.get('submissions', []))}"
            )
            rows.append(
                [
                    (
                        f"عرض المخالفة {page * 10 + len(lines)}",
                        f"protect:rule:{key}:view:0:{page}",
                    )
                ]
            )
        if page:
            rows.append([("◀️ السابق", f"protect:rules:{page - 1}")])
        if (page + 1) * 10 < len(models):
            rows.append([("التالي ▶️", f"protect:rules:{page + 1}")])
        rows.append([("↩️ رجوع إلى الرسائل المحفوظة", "protect:knowledge:0")])
        await self.h["_panel_replace"](
            query,
            "نماذج المخالفات المشتركة لكل المجموعات\nتُستخدم للتعرف على المخالفات المتشابهة؛ لا يُنفذ إجراء قديم عند الاعتماد.\n"
            + (notice + "\n" if notice else "") + ("\n".join(lines) or "لا نماذج"),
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

    def bulk_review_candidates(self, store):
        # The only creation path for a violation entry with a human actor is a
        # verified moderator decision or an explicitly authorized fingerprint submission.
        # Unresolved member reports are incidents, not rules. Do not re-enable
        # stopped models or entries, or modify safe examples or restrictions.
        state = self.state() or {}
        for key, entry in store["entries"].items():
            if (entry.get("polarity") != "violation" or entry.get("enabled") is not True
                    or entry.get("level") not in ("pending", "acquired")
                    or not entry.get("actor_id")):
                continue
            model = state.get("models", {}).get(entry.get("model"))
            if model and (not model.get("enabled") or model.get("blocked_learning")):
                continue
            prior = state.get("incidents", {}).get(entry.get("source_incident"), {})
            if prior.get("corrected_decision") == "safe" or prior.get("decision") == "safe":
                continue
            yield key, entry

    async def knowledge_control(self, query, bot, uid, data, *, notice=""):
        if not await self.central(bot, uid):
            return
        if not self.h["_is_bot_owner"](uid) and await self.console.central_scope(bot, uid) != self.console.groups():
            return
        store = self.knowledge()
        levels = {
            "reference": "معتمدة للرصد",
            "acquired": "مضافة من المراجعات السابقة",
            "pending": "تحتاج اعتماد الإدارة",
            "disabled": "متوقفة عن الرصد",
        }
        if data[1] == "knowledge" and len(data) > 2 and data[2] == "archive":
            pages = store.get("auto_archive_pages", [])
            if not pages:
                return await self.knowledge_control(query, bot, uid, ["protect", "knowledge", "0"], notice="الأرشيف فارغ.")
            # Page IDs are stable even when newer pages are appended.
            batch = min(max(0, int(data[3])), len(pages) - 1) if len(data) > 3 else len(pages) - 1
            offset = max(0, int(data[4])) if len(data) > 4 else 0
            ref = pages[batch]
            records = await self.load_auto_archive_page(bot, ref)
            back = [("↩️ رجوع إلى المخالفات", "protect:knowledge:0")]
            if records is None:
                await self.h["_panel_replace"](query, "تعذر قراءة الأرشيف مؤقتاً؛ لم تُحذف بياناته.",
                    reply_markup=self.markup([[("إعادة المحاولة", f"protect:knowledge:archive:{batch}:{offset}")], back]))
                return
            items = sorted(records.values(), key=lambda e: (e.get("at", 0), e["id"]), reverse=True)
            offset = min(offset, max(0, (len(items) - 1) // 5))
            lines = [f"أرشيف الرصد التلقائي · الدفعة {batch + 1}/{len(pages)}",
                     f"صفحة {offset + 1}/{max(1, (len(items) + 4) // 5)}"]
            for e in items[offset*5:offset*5+5]:
                latest = self.cached_auto_entry(e["id"])
                override = self.knowledge().get("auto_archive_overrides", {}).get(e["id"], {})
                latest_ref = archive_page_for(self.knowledge(), e["id"])
                if override or (latest and (not latest.get("enabled") or latest.get("corrected_safe"))):
                    status = "موقوف / مصحح"
                elif latest_ref and latest_ref["sha256"] != ref["sha256"]:
                    status = "نسخة تاريخية"
                else:
                    status = "متاح للرصد"
                lines.append(f"{adaptive.CATEGORIES.get(e['category'], e['category'])} · {status}\n{str(e.get('excerpt', ''))[:220]}")
            rows = []
            nav = []
            if offset:
                nav.append(("◀️ السابق", f"protect:knowledge:archive:{batch}:{offset-1}"))
            if (offset + 1)*5 < len(items):
                nav.append(("التالي ▶️", f"protect:knowledge:archive:{batch}:{offset+1}"))
            if nav:
                rows.append(nav)
            batches = []
            if batch:
                batches.append(("دفعة أقدم", f"protect:knowledge:archive:{batch-1}:0"))
            if batch + 1 < len(pages):
                batches.append(("دفعة أحدث", f"protect:knowledge:archive:{batch+1}:0"))
            if batches:
                rows.append(batches)
            rows.append(back)
            await self.h["_panel_replace"](query, "\n\n".join(lines), reply_markup=self.markup(rows))
            return
        if data[1] == "entry":
            key, action = data[2:4]
            page = max(0, int(data[4])) if len(data) > 4 else 0
            automatic = key in store.get("auto_entries", {})
            entry = store.get("auto_entries", {}).get(key) if automatic else store["entries"].get(key)
            if not entry and archive_page_for(store, key):
                ref = archive_page_for(store, key)
                batch = store["auto_archive_pages"].index(ref)
                return await self.knowledge_control(query, bot, uid, ["protect", "knowledge", "archive", str(batch), "0"])
            if not entry:
                return
            if action not in ("view", "approve", "disable", "delete", "undo"):
                return
            if automatic and (action == "approve" or (action == "undo" and entry.get("corrected_safe"))):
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
                    if not history or "before" not in history[-1]:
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
                saved = await self.persist(bot)
                if not saved:
                    entry.update(enabled=False, level="disabled")
                    if model:
                        model["enabled"] = False
                    self.h["save_state"](sync=True)
            source = (
                (self.state() or {})
                .get("incidents", {})
                .get(entry.get("source_incident"))
            )
            sample = self.incident_sample(source) if source else None
            excerpt = (sample or {}).get("text") or (
                "مقتطف محفوظ (بيانات التواصل محجوبة): " + entry["excerpt"]
                if automatic and entry.get("excerpt") else
                "النص الأصلي غير محفوظ؛ الخصائص المحددة موثقة في السجل الخاص."
            )
            excerpt = re.sub(r"https?://\S+", "[رابط في الأصل]", excerpt).replace(
                "@", "＠"
            )
            item = "المخالفة" if entry["polarity"] == "violation" else "الرسالة السليمة"
            level_label = ("تعلم تلقائي نشط" if entry.get("enabled") else "تعلم تلقائي متوقف") if automatic else levels[entry['level']]
            text = (
                f"{item}: {level_label}\n"
                f"القرار السابق: {human(entry['polarity'])}\nالمصدر: {self.actor_name(entry.get('actor_id'), entry.get('actor_name'))}\n"
                f"المجموعة: {self.group_title(entry['chat_id'])}\nالتاريخ: {self.saudi_time(entry.get('at'))}\n"
                f"التصنيف: {adaptive.CATEGORIES.get(entry.get('category'), 'نمط محدد معتمد بشريًا')}\n"
                "الرسالة:\n"
                + excerpt[:900]
                + "\n\nالتشابه وحده لا يؤدي إلى عقوبة تلقائية."
            )
            if action != "view":
                text += "\n\n✅ حُفظ القرار." if saved else "\n\n⚠️ لم يتأكد الحفظ؛ القاعدة متوقفة احتياطيًا."
            rows = []
            if entry["enabled"]:
                rows.append([("إيقاف رصد هذا المثال", f"protect:entry:{key}:disable:{page}")])
            if entry.get("history") and "before" in entry["history"][-1] and not (automatic and entry.get("corrected_safe")):
                rows.append([("إلغاء آخر تعديل", f"protect:entry:{key}:undo:{page}")])
            if model := (self.state() or {}).get("models", {}).get(entry.get("model")):
                rows.append(
                    [
                        (
                            "المخالفة المرتبطة ومن قُيّد بسببها",
                            f"protect:rule:{entry['model']}:view:0:k{page}",
                        )
                    ]
                )
            rows.append([("↩️ رجوع إلى الصفحة السابقة", f"protect:knowledge:{page}")])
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
        if len(data)>2 and data[2] == "approve_all":
            return await self.console.batch_prompt(query, bot, uid, "examples", int(data[3]) if len(data)>3 else 0)
        automatic_entries = store.get("auto_entries", {})
        entries = sorted([*store["entries"].items(), *automatic_entries.items()],
                         key=lambda pair: pair[1].get("at", 0), reverse=True)
        page = max(
            0,
            min(int(data[2]) if len(data) > 2 else 0, max(0, (len(entries) - 1) // 10)),
        )
        rows, lines = (
            [],
            [
                "قواعد الرصد",
                f"الصفحة {page + 1} من {max(1, (len(entries) + 9) // 10)}",
                notice,
            ],
        )
        eligible = sum(1 for _ in self.bulk_review_candidates(store))
        used = len(store["entries"])
        model_used = len((self.state() or {}).get("models", {}))
        archived = sum(page["count"] for page in store.get("auto_archive_pages", ()))
        lines.append(f"المخالفات المحفوظة: {used} · تعلم تلقائي نشط: {len(automatic_entries)} · سجلات مؤرشفة: {archived}.")
        if len(automatic_entries) >= AUTO_ARCHIVE_THRESHOLD:
            lines.append("الأرشفة التلقائية قيد الانتظار؛ الحماية مستمرة ولا تُحذف القواعد السابقة.")
        self.schedule_auto_archive(bot)
        if (
            used >= int(MAX_KNOWLEDGE_ENTRIES * 0.8)
            or model_used >= int(MAX_MODELS * 0.8)
        ):
            lines.append(
                "تنبيه: اقتربت ذاكرة الرصد من سعتها القصوى. لا حذف تلقائي."
            )
        for index, (key, entry) in enumerate(
            entries[page * 10 : page * 10 + 10], page * 10 + 1
        ):
            level_label = ("تعلم تلقائي نشط" if entry.get("enabled") else "تعلم تلقائي متوقف") if key in automatic_entries else levels[entry['level']]
            label = f"{index}. {human(entry['polarity'])} · {level_label}"
            rows.append([(label, f"protect:entry:{key}:view:{page}")])
        nav = []
        if page:
            nav.append(("◀️ السابق", f"protect:knowledge:{page - 1}"))
        if (page + 1) * 10 < len(entries):
            nav.append(("التالي ▶️", f"protect:knowledge:{page + 1}"))
        if nav:
            rows.append(nav)
        if archived:
            rows.append([("عرض أرشيف الرصد", "protect:knowledge:archive")])
        rows.extend(
            [
                [("المخالفات المشتركة لكل المجموعات", "protect:rules:0")],
                [("↩️ رجوع إلى مجموعات الحماية", "protect:home")],
            ]
        )
        await self.h["_panel_replace"](
            query, "\n".join(lines), reply_markup=self.markup(rows)
        )

    def member_report_enabled(self, cid):
        return (
            self.mode(cid) != "OFF"
            and (self.state() or {}).get("groups", {}).get(str(cid), {}).get("member_reports") is True
            and not self.h["_release_locked"]()
        )

    def admit_member_report(self, update, context):
        """No Telegram API, IO, model, or unbounded task creation at ingress."""
        actor = update.effective_user
        if getattr(actor, "is_bot", False) or self.member_report_queue.full():
            return False
        now = time.monotonic()
        while self.member_report_global and now - self.member_report_global[0] >= 60:
            self.member_report_global.popleft()
        if len(self.member_report_global) >= MEMBER_REPORT_GLOBAL_PER_MINUTE:
            return False
        # The ordered map is capped; do not evict live quotas under pressure.
        while self.member_report_users:
            first = next(iter(self.member_report_users.values()))
            if now - first[-1] < 3600:
                break
            self.member_report_users.popitem(last=False)
        history = self.member_report_users.get(actor.id)
        if history is None:
            if len(self.member_report_users) >= MEMBER_REPORT_USER_LIMIT:
                return False
            history = deque()
        while history and now - history[0] >= 3600:
            history.popleft()
        if len(history) >= MEMBER_REPORT_USER_PER_HOUR:
            return False
        message = update.effective_message
        sample = content(message)
        if not sample["text"] and not sample["attachments"]:
            return False
        # Avoid retaining full Update/Message trees in the bounded queue.
        origin = getattr(message, "forward_origin", None)
        origin_id = getattr(getattr(origin, "sender_user", None), "id", None) or getattr(getattr(origin, "sender_chat", None), "id", None) or getattr(getattr(origin, "chat", None), "id", None)
        ingress_key = (actor.id, sample["source_fingerprint"], getattr(origin, "type", None), self.stamp(getattr(origin, "date", None)), origin_id, getattr(origin, "message_id", None))
        while self.member_report_ingress_seen and now - next(iter(self.member_report_ingress_seen.values())) >= 3600:
            self.member_report_ingress_seen.popitem(last=False)
        if ingress_key in self.member_report_ingress_seen and now - self.member_report_ingress_seen[ingress_key] < 10:
            return False
        if len(self.member_report_ingress_seen) >= MEMBER_REPORT_SEEN_LIMIT:
            return False
        request = (actor.id, SimpleNamespace(forward_origin=origin), sample, now, self.generation)
        self.member_report_queue.put_nowait(request)
        self.member_report_ingress_seen[ingress_key] = now
        history.append(now)
        self.member_report_users[actor.id] = history
        self.member_report_users.move_to_end(actor.id)
        self.member_report_global.append(now)
        if self.member_report_worker is None or self.member_report_worker.done():
            self.member_report_worker = self.h["_background_task"](
                self.drain_member_reports(context.bot)
            )
        return True

    async def drain_member_reports(self, bot):
        while not self.member_report_queue.empty():
            uid, origin, sample, received, generation = self.member_report_queue.get_nowait()
            try:
                # Let ordinary group protection/media work have first claim.
                while not self.queue.empty() or not self.media_queue.empty():
                    if time.monotonic() - received > MEMBER_REPORT_TTL:
                        break
                    await asyncio.sleep(0.25)
                if generation != self.generation or time.monotonic() - received > MEMBER_REPORT_TTL:
                    continue
                result = await self.review_member_report(bot, uid, origin, sample, generation)
                # At most ONE attempt per admitted report; no retry, no follow-up
                # on later admin decisions, duplicate reports stay silent.
                if result and generation == self.generation and not self.h["_release_locked"]():
                    try:
                        await asyncio.wait_for(bot.send_message(chat_id=uid, text=result), timeout=4)
                    except Exception:
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.h["logger"].warning("member_report_failed type=%s", type(exc).__name__)
            finally:
                self.member_report_queue.task_done()
            # Keep report throughput below the Telegram/API priority paths.
            await asyncio.sleep(1)

    async def review_member_report(self, bot, uid, origin, sample, generation):
        unresolved = "شكراً لمساهمتك. تعذر التحقق من مصدر البلاغ؛ أرسله إلى مشرف المجموعة. لم يُتخذ إجراء."
        if generation != self.generation or self.h["_release_locked"]():
            return None
        source = self.resolve_forward(origin, sample)
        if not source:
            return unresolved
        cid, mid = source["chat_id"], source["message_id"]
        if cid == self.h.get("TG_BACKUP_CHAT_ID") or not self.member_report_enabled(cid):
            return None
        # One lookup for the proved source group, never a membership scan.
        try:
            member = await asyncio.wait_for(bot.get_chat_member(cid, uid), timeout=3)
        except Exception:
            return unresolved
        if getattr(member, "status", None) not in ("member", "administrator", "creator", "restricted"):
            return None
        if getattr(member, "status", None) == "restricted" and not getattr(member, "is_member", False):
            return None
        if getattr(getattr(member, "user", None), "is_bot", False):
            return None
        if generation != self.generation or not self.member_report_enabled(cid):
            return None
        proof = sample["source_fingerprint"]
        key = (cid, mid, proof)
        # Mark duplicates only after the reporter's membership is verified.
        now = time.monotonic()
        while self.member_report_seen and now - next(iter(self.member_report_seen.values())) >= 3600:
            self.member_report_seen.popitem(last=False)
        while len(self.member_report_seen) >= MEMBER_REPORT_SEEN_LIMIT:
            self.member_report_seen.popitem(last=False)
        state = self.state()
        if state is None:
            return None
        base = self.incident_id(cid, mid)
        iid = state.get("message_incidents", {}).get(base, base)
        current = state.get("incidents", {}).get(iid)
        if current and current.get("proof") == proof:
            if current.get("decision") == "violation" and not incident_pending(current):
                self.member_report_seen[key] = now
                return "شكراً لمساهمتك. سبق حذف الرسالة بعد التحقق من المخالفة."
            if current.get("decision"):
                if not incident_pending(current):
                    return "شكراً لمساهمتك. سبق تسجيل قرار بشأن هذه الرسالة."
                self.queue_review_refresh(bot, current)
                # Keep incomplete execution in the same review queue. A member
                # report cannot silently retry an uncertain punitive request.
                return "شكراً لمساهمتك. القرار مسجل لكن التنفيذ غير مكتمل؛ الحالة بانتظار استكمال المشرف في لوحة الحماية."
            event = next((e for e in reversed(state.get("events", []))
                          if e.get("incident_id", self.incident_id(cid, e["message_id"])) == iid), None)
            attempts = event.get("notice_attempts", {}) if event else {}
            if "sent" in attempts.values():
                self.member_report_seen[key] = now
                return "شكراً لمساهمتك. البلاغ مسجل مسبقاً وقُبل إشعار المشرف عبر تيليجرام."
            if event is None:
                self.event(cid, source["user_id"], mid,
                           Verdict(current.get("review_level") or "suspect",
                                   current.get("review_reason") or "member_report"),
                           "review_only", notify=False, persist=False)
                event = state["events"][-1]
            # The membership/proof check and hourly duplicate cap already ran.
            # Only definitive non-deliveries may be retried, never uncertain sends.
            for recipient, status in list(event.get("notice_attempts", {}).items()):
                old_error = event.get("notice_errors", {}).get(recipient)
                if status in ("not_delivered", "revoked", "cancelled", "source_unavailable") or (
                    status == "failed_or_uncertain" and old_error in (
                        "recipient_blocked_bot", "recipient_has_not_started_bot", "chat_not_found",
                        "Forbidden", "BadRequest", "RetryAfter",
                    )
                ):
                    event["notice_attempts"].pop(recipient, None)
            event["notice_closed"] = False
            if await self.persist(bot, wait_remote=False):
                self.arm_notice(cid)
            return "شكراً لمساهمتك. البلاغ مسجل، لكن لم يتأكد إشعار المشرف؛ سيحاول النظام تسليمه عند الإمكان. يمكنك التواصل مع المشرف مباشرة."
        if current:
            return unresolved  # Do not replace another content revision.
        # Reuse original OCR/visual evidence when available; never initiate a
        # new download or a video/OCR task solely from an untrusted report.
        indexed = self.security_index.get(f"{cid}:{mid}", {})
        original = indexed.get("sample", {})
        if indexed.get("source", {}).get("proof") == proof and original.get("source_fingerprint") == proof:
            sample = copy.deepcopy(original)
        # Independently proved original content uses the very same hybrid path
        # as direct/edited messages. The reporter's accusation is never evidence.
        await self.process(bot, cid, source["user_id"], mid, sample, generation, time.monotonic())
        current = state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base))
        if current:
            if not incident_pending(current):
                return "شكراً لمساهمتك. عولجت الرسالة وفق سياسة المجموعة ونتائج التنفيذ مسجلة."
            return "شكراً لمساهمتك. الحالة بانتظار مراجعة المشرف أو استكمال التنفيذ في لوحة الحماية."
        verdict = Verdict("safe")
        # Recheck the emergency switch and the proof after background analysis.
        if generation != self.generation or not self.member_report_enabled(cid):
            return None
        current_source = self.resolve_forward(origin, sample)
        if not current_source or (current_source["chat_id"], current_source["message_id"]) != (cid, mid):
            return unresolved
        state = self.state()
        if state is None or state.get("incidents", {}).get(state.get("message_incidents", {}).get(base, base)):
            return None
        media_unverified = bool(sample.get("attachments") and not sample.get("visual_hashes") and not sample.get("analysis_text"))
        if verdict.level == "safe" and not media_unverified and not str(sample.get("text", "")).strip():
            return "شكراً لمساهمتك. لا يوجد نص أو دليل قابل للمراجعة؛ لم يُتخذ إجراء."
        pending = [r for r in state.get("incidents", {}).values() if r.get("kind") == "member_report" and not r.get("decision")]
        if len(pending) >= MEMBER_REPORT_PENDING_TOTAL or sum(r.get("chat_id") == cid for r in pending) >= MEMBER_REPORT_PENDING_GROUP:
            return "شكراً لمساهمتك. قائمة المراجعة ممتلئة حالياً؛ أرسل البلاغ إلى مشرف المجموعة. لم يُعتمد البلاغ."
        # An accusation with no independent policy evidence stays review only.
        incident = self.incident(cid, source["user_id"], mid, sample, kind="member_report", source=source)
        incident["review_level"] = "suspect"
        incident["review_reason"] = ("member_report_media_unverified" if media_unverified else
                                     "member_report_unconfirmed" if verdict.level == "safe" else (verdict.reason or "member_report"))
        incident["category"] = verdict.reason if verdict.reason in adaptive.CATEGORIES else "unsolicited"
        review = Verdict("suspect", incident["review_reason"], verdict.model)
        self.event(cid, source["user_id"], mid, review, "review_only", notify=False, persist=False)
        for event in reversed(state["events"]):
            if event.get("incident_id") == incident["id"]:
                event["notice_closed"] = False
                break
        if not await self.persist(bot, wait_remote=False):
            state["incidents"].pop(incident["id"], None)
            state["events"][:] = [e for e in state["events"] if e.get("incident_id") != incident["id"]]
            self.member_report_seen.pop(key, None)
            return "شكراً لمساهمتك. تعذر حفظ البلاغ؛ أرسله إلى مشرف المجموعة."
        self.arm_notice(cid)
        return "شكراً لمساهمتك في حماية المجموعة. سُجل البلاغ للمراجعة لدى المشرفين. لم يُعتمد كقاعدة للرصد أو تُفرض عقوبة تلقائياً."

    def queue_member_forward(self, update, context):
        return True  # Ordinary member forwards are silently discarded.

    def reporter_result(self, sample, decision, incident=None, cid=None, reporter_name=None):
        # Public-facing receipt: deliberately never include decision actor metadata.
        sample = sample or {}
        label = {"safe": "🟢 تم حسم بلاغك — المحتوى سليم", "violation": "🔴 تم حسم بلاغك — محتوى مخالف", "close": "تم إغلاق البلاغ دون اعتماد مخالفة"}.get(decision, "🟠 البلاغ بانتظار المراجعة")
        lines = ["🛡️ OK | مركز الرصد والحماية", "", label,
                 "👤 المبلّغ: " + str(reporter_name or (incident or {}).get("forward_reporter_name") or "غير موثق"),
                 "📍 المجموعة: " + (self.group_title(cid) if cid else "المصدر الأصلي غير موثق"),
                 "📝 القرينة: " + str(sample.get("text") or sample.get("analysis_text") or "مرفق بدون نص")[:1200]]
        if decision == "violation" and incident:
            closure = incident.get("administrative_closure") or {}
            if closure.get("remote_confirmed") is True:
                lines.append("تم الاعتماد الإداري دون إجراء جديد.")
            else:
                result = incident.get("results") or {}
                lines.append("الحذف: " + ("✅ مؤكد" if result.get("delete") is True else "لم يتأكد"))
                lines.append("التقييد: " + ("✅ مؤكد" if result.get("restrict") is True else "لم يتأكد"))
        lines.extend(("", "شكرًا لحرصك ومساهمتك في حماية المجموعة."))
        return "\n".join(lines)

    async def notify_forward_reporters(self, bot, incident):
        closure = incident.get("administrative_closure") or {}
        closed = closure.get("phase") == "committed" and closure.get("remote_confirmed") is True
        decision = closure.get("verdict") if closed else incident.get("corrected_decision") or incident.get("decision")
        if decision not in ("safe", "violation") or (not closed and incident.get("outcome_saved") is False):
            return
        ids = set(incident.get("forward_reporter_ids") or [])
        if incident.get("forward_reporter_id"):
            ids.add(incident["forward_reporter_id"])
        sent = incident.setdefault("forward_report_notified", {})
        for uid in ids:
            if sent.get(str(uid)) == decision:
                continue
            try:
                await asyncio.wait_for(bot.send_message(uid, self.reporter_result(self.incident_sample(incident), decision, incident, incident.get("chat_id"), (incident.get("forward_reporter_names") or {}).get(str(uid)))), timeout=5)
                sent[str(uid)] = decision
            except Exception as exc:
                self.trace("forward_report_notice", incident.get("chat_id", 0), result="failed", error=api_failure(exc))
        if ids:
            await self.persist(bot, wait_remote=False)

    async def classify_forward_report(self, bot, sample, cid):
        state = self.state() or {}
        knowledge = await self.auto_knowledge_view(bot, sample, self.knowledge())
        rules = state.get("models", {})
        try:
            rules, knowledge = await self.records.classification_view(bot, sample, rules, knowledge)
        except Exception:
            return Verdict("suspect", "archived pattern requires verified recall")
        index = adaptive.build_fingerprint_index(rules, knowledge.get("entries", {}))
        verdict = await asyncio.to_thread(classify, sample, rules, cid, False, knowledge, index)
        text = sample.get("analysis_text") or sample.get("text", "")
        if verdict.level != "confirmed" and verdict.reason not in ("archived pattern requires verified recall", "archived correction requires review", "accepted exact weak context; no new danger"):
            signal = await asyncio.to_thread(semantic_analysis.review_signal, text)
            category = semantic_analysis.corroborated_enforcement_overlay(verdict.level, verdict.reason, signal, text)
            if category:
                return Verdict("confirmed", "corroborated semantic " + category, adaptive.context_model_key(category))
            if verdict.level == "safe" and semantic_analysis.review_only_overlay(verdict.level, verdict.reason, signal):
                verdict = Verdict("suspect", "semantic review")
        return verdict

    async def unscoped_report_reviewers(self, bot):
        groups = set(self.console.groups())
        owners = {int(value) for value in self.h.get("BOT_OWNER_IDS", ())}
        candidates = {int(value) for value, grant in self.h["_admin_delegates"]().items() if str(value).isdigit() and isinstance(grant, dict) and grant.get("active") and grant.get("protection_central", True) is True and grant.get("protection_groups") is None}
        return owners | {uid for uid in candidates - owners if groups and groups <= await self.console.allowed(bot, uid, "decide")}

    async def enqueue_historical_forward(self, bot, message, incident, uid):
        iid = incident["id"]
        existing = self.forward_decision_jobs.get(iid)
        if existing is not None and not existing.done():
            await message.reply_text("⏳ طلب اعتماد هذه الحالة قيد المعالجة؛ لم يتأكد الحفظ بعد.")
            return
        if len(self.forward_decision_jobs) >= 8:
            await message.reply_text("⚠️ ازدحام طلبات الاعتماد التاريخي؛ لم يُسجل هذا الطلب. أعد المحاولة بعد قليل.")
            return
        # This receipt explicitly confirms only admission, not execution or durability.
        async def run():
            try:
                try:
                    await asyncio.wait_for(message.reply_text("⏳ تم استلام طلب الاعتماد التاريخي؛ لم يتأكد الحفظ ولم تنفذ عقوبة جديدة."), timeout=2)
                except Exception as exc:
                    self.trace("historical_forward_receipt", incident["chat_id"], incident["message_id"],
                               result="unconfirmed", error=type(exc).__name__)
                ok = await self.decide(bot, incident, "violation", uid,
                                       verdict=Verdict("confirmed", "authorized moderator report"))
                current = (self.state() or {}).get("incidents", {}).get(iid, incident)
                if not await self.authorized(bot, uid, current["chat_id"], capability="details"):
                    return
                await message.reply_text(self.execution_notice_html(current, fresh=bool(ok)),
                                         parse_mode="HTML", disable_web_page_preview=True)
            except Exception as exc:
                self.trace("historical_forward", incident["chat_id"], incident["message_id"],
                           result="failed", error=type(exc).__name__)
            finally:
                self.forward_decision_jobs.pop(iid, None)
        self.forward_decision_jobs[iid] = self.h["_background_task"](run(), service=True)

    async def private_input(self, update, context):
        """Private forwarded evidence: human authorization and Telegram source are distinct.

        Verified decision makers approve immediately; ordinary group admins only report.
        Never sanction an unproven original chat, message or user based on forwarding.
        """
        message = update.effective_message
        chat = update.effective_chat
        user = update.effective_user
        if not message or not chat or chat.type != "private" or not getattr(message, "forward_origin", None):
            return False
        if not user:
            return True
        uid = user.id
        owner = bool(self.h["_is_bot_owner"](uid))
        central_groups = await self.console.central_scope(context.bot, uid)
        grant = self.h["_admin_delegates"]().get(str(uid), {})
        admin_groups = set()
        for cid, members in self.h.get("known_chats_admins", {}).items():
            if uid in members or str(uid) in members:
                try: admin_groups.add(int(cid))
                except (TypeError, ValueError): pass
        if not (owner or central_groups or grant.get("active") or admin_groups):
            return True
        header = "<b>🛡️ " + html.escape(OK_IDENTITY) + "</b>"
        reporter = '<a href="tg://user?id=' + str(uid) + '">' + html.escape(str(user.full_name)) + '</a>'
        async def receipt(title, details):
            extra = ""
            try:
                current_sample = content(message)
                current_source = self.resolve_forward(message, current_sample)
                if current_source:
                    offender = html.escape(str(current_source.get("sender_name") or current_source.get("user_id") or "غير متاح"))
                    quote = html.escape((current_sample.get("text") or current_sample.get("analysis_text") or "مرفق بدون نص")[:500])
                    extra = "\n👤 المخالف: " + offender + "\n💬 اقتباس الرسالة: «" + quote + "»"
            except Exception:
                extra = ""
            await message.reply_text(header + "\n" + title + "\n━━━━━━━━━━━━\n" +
                                     details + extra + "\n👤 المبلّغ: " + reporter +
                                     "\n📅 " + self.saudi_time(time.time()),
                                     parse_mode="HTML", disable_web_page_preview=True)
        if self.h["_release_locked"]():
            await receipt("🔒 البوت في وضع التحديث", "تم استلام التحويل، لكن لا يمكن اعتماد بلاغات جديدة أثناء القفل.")
            return True
        sample = content(message)
        if not sample.get("text") and not sample.get("attachments"):
            await receipt("⚠️ تحويل بلا دليل", "لا يظهر نص أو مرفق يمكن تسجيله.")
            return True
        source = self.resolve_forward(message, sample)
        if source is None:
            authorized = set(self.console.groups()) if owner else (
                await self.console.allowed(context.bot, uid, "decide") &
                await self.console.allowed(context.bot, uid, "execute"))
            if authorized:
                source = self.resolve_duplicate_forward(message, sample, authorized)
        cid = int(source["chat_id"]) if source else None
        # Do not infer authorization from arbitrary cached membership for a
        # forward pointing at another group. Verify it against that group.
        verified_group_admin = False
        if source and not owner and cid not in central_groups:
            try:
                member = await asyncio.wait_for(context.bot.get_chat_member(cid, uid), timeout=4.0)
                verified_group_admin = member.status in ("administrator", "creator")
            except Exception:
                verified_group_admin = False
            if not verified_group_admin:
                await receipt("⚠️ المصدر غير مخوّل", "وصل التحويل، لكن لم تتأكد صلاحيتك للإبلاغ عن هذه المجموعة.")
                return True
        # `decide` requires a per-group grant; grant presence by itself is not
        # equivalent to the decision privilege. Only BOTH capabilities suffice.
        decision_scope = (
            owner or bool(source and await self.console.may(context.bot, uid, cid, "decide")
                          and await self.console.may(context.bot, uid, cid, "execute"))
        )
        if source is None and not owner:
            # A central manager may approve a source-less learning sample only
            # when granted both capabilities in at least one protected group.
            for candidate in central_groups:
                if (await self.console.may(context.bot, uid, candidate, "decide")
                        and await self.console.may(context.bot, uid, candidate, "execute")):
                    decision_scope = True
                    break
        if not source:
            if not decision_scope:

                # A source-less supervisor report must still be actionable from
                # the alert itself.  Persist a small review ticket so the
                # authorized administrator can classify it without hunting for
                # another menu.  The ticket never invents a Telegram target: a
                # violation decision teaches the content only; it does not claim
                # that deletion/restriction happened when the original source is
                # unavailable.
                state = self.initialized()
                rid = hashlib.sha256((str(uid) + ":" + sample["source_fingerprint"]).encode()).hexdigest()[:12]
                reports = state.setdefault("forward_reports", {})
                if rid in reports:
                    previous = reports[rid]
                    if previous.get("status") not in (None, "open"):
                        await message.reply_text(self.reporter_result(previous.get("sample"), previous.get("status"), reporter_name=str(user.full_name)))
                        return True
                else:
                    reports[rid] = {
                        "id": rid, "reporter_id": int(uid),
                        "reporter_name": str(user.full_name)[:120],
                        "sample": copy.deepcopy(sample),
                        "created_at": time.time(), "status": "open",
                    }
                if not await self.persist(context.bot, wait_remote=False):
                    await receipt("⚠️ تعذر تسجيل البلاغ", "يرجى إعادة التحويل.")
                    return True
                delivered = reports[rid].setdefault("notice_delivered", {})
                for admin_id in sorted(await self.unscoped_report_reviewers(context.bot)):
                    if delivered.get(str(admin_id)):
                        continue
                    try:
                        keyboard = self.h["InlineKeyboardMarkup"]([
                            [self.h["InlineKeyboardButton"]("✅ اعتماد مخالفة", callback_data=f"protect:forwardreport:{rid}:violation"),
                             self.h["InlineKeyboardButton"]("🟢 محتوى سليم", callback_data=f"protect:forwardreport:{rid}:safe")],
                            [self.h["InlineKeyboardButton"]("👤 فتح حساب المشرف والرد عليه", url=f"tg://user?id={uid}")],
                            [self.h["InlineKeyboardButton"]("❌ إغلاق البلاغ", callback_data=f"protect:forwardreport:{rid}:close")],
                        ])
                        sent_notice = await asyncio.wait_for(context.bot.send_message(
                            chat_id=admin_id, parse_mode="HTML",
                            text=header + "\n🔎 <b>بلاغ مشرف يحتاج مراجعة</b>\n" +
                                 "👤 المشرف: " + reporter + "\n" +
                                 "📎 الدليل: " + html.escape((sample.get("text") or "مرفق بدون نص")[:500]) +
                                 "\n📍 المصدر الأصلي غير موثق؛ لا تنفيذ تلقائياً.\n" +
                                 "اختر القرار من الأزرار أدناه.\n📅 " + self.saudi_time(time.time()),
                            reply_markup=keyboard,
                        ), timeout=5.0)
                        delivered[str(admin_id)] = sent_notice.message_id
                        self.h["save_state"](sync=True)
                    except Exception as exc:
                        self.trace("forward_admin_notice", 0, actor=uid, recipient=admin_id, result="failed", error=api_failure(exc))
                await receipt("📨 تم تسجيل البلاغ", "البلاغ بانتظار المراجعة." if delivered else "تم حفظ البلاغ؛ لم يتأكد تسليم الإشعار بعد.")
                return True
            # Accept a trusted forward as a content reference only. It cannot
            # establish who to punish or which message to delete.
            eligible = sorted({int(k) for k,v in self.h.get("known_chats", {}).items()
                               if v.get("type") in ("group", "supergroup") and self.mode(int(k)) != "OFF"})
            if not eligible:
                await receipt("⚠️ تعذر حفظ المرجع", "لا توجد مجموعة حماية مفعّلة لحفظ هذا المثال.")
                return True
            reference_cid = eligible[0]
            if not owner and reference_cid not in central_groups:
                matching = [c for c in eligible if c in central_groups]
                if not matching:
                    await receipt("⚠️ صلاحية اعتماد غير متاحة", "تم الاستلام؛ لا توجد مجموعة مخولة لتسجيل التعلم.")
                    return True
                reference_cid = matching[0]
            # The standalone record is a training reference, not an incident
            # and never increments the enforcement or incident counters.
            model = self.learn_exact(sample, reference_cid, uid, trusted=True)
            if not model:
                await receipt("⚠️ تعذر حفظ المعرفة", "المثال غير كافٍ أو وصلت ذاكرة النماذج إلى حدها.")
                return True
            training_reference = {
                "id": "forward-reference:" + sample["source_fingerprint"][:20],
                "chat_id": reference_cid, "proof": sample["source_fingerprint"],
                "sample": sample, "decided_at": time.time(), "model": model,
            }
            learned = self.learn_context(training_reference, "violation", uid)
            saved = bool(learned and await self.persist(context.bot, wait_remote=False))
            self.trace("forward_approved_reference", reference_cid, result="local_saved" if saved else "not_saved", actor=uid)
            await receipt("✅ تم اعتماد المخالفة نهائياً" if saved else "⚠️ لم يكتمل اعتماد المرجع",
                          ("✅ القرار الإداري نهائي وتم تثبيت المخالفة في المعرفة.\n"
                           "📍 لم يرسل Telegram مرجعاً قابلاً للتنفيذ للرسالة الأصلية؛ لذلك لا يمكن حذف الأصل أو تقييد صاحبه من هذا التحويل وحده."
                           if saved else "تعذر تثبيت المعرفة؛ لم يُسجل القرار كمرجع دائم."))
            return True
        if self.mode(cid) == "OFF":
            await receipt("🟡 الحماية متوقفة", "المجموعة محددة لكن وضع الحماية متوقف؛ لم يُنفذ حذف أو تقييد.")
            return True
        incident = self.incident(cid, source["user_id"], source["message_id"], sample,
                                 kind="manual", source=source)
        if incident.get("proof") != source.get("proof"):
            await receipt("⚠️ مصدر غير مطابق", "اختلفت بصمة الدليل عن الأصل المحفوظ؛ لم يُنفذ إجراء.")
            return True
        if source.get("generation") == self.generation and source.get("user_id") == incident.get("user_id"):
            incident["source"] = copy.deepcopy(source)
        closure = incident.get("administrative_closure") or {}
        closed = closure.get("phase") == "committed" and closure.get("remote_confirmed") is True
        retry_forward = (decision_scope and not closed and incident.get("decision") == "violation"
                         and not incident.get("corrected_decision") and not incident.get("cancelled")
                         and not self.historical_source_missing(incident) and not self.review_complete(incident)
                         and await self.authorized(context.bot, uid, cid, capability="execute"))
        if (incident.get("decision") or closed) and not retry_forward:
            decision = closure.get("verdict") if closed else incident.get("corrected_decision") or incident.get("decision")
            if decision_scope:
                if decision == "violation" and self.cross_group_parent_valid(self.state(), incident, cid, incident.get("user_id"), incident.get("proof")):
                    incident["cross_group_phase"] = "pending"
                    incident["cross_group_pending_at"] = time.time()
                    if await self.persist(context.bot, wait_remote=False):
                        self.queue_duplicate_sweep(context.bot, incident)
                await self.execution_receipt(context.bot, uid, incident, fresh=False)
            else:
                await message.reply_text(self.reporter_result(sample, decision, incident, cid, str(user.full_name)))
            return True
        if decision_scope:
            incident["moderator_review"] = True
            self.remember_actor(user, cid)
            # Historical approvals still require remote confirmation, but must
            # never occupy the sequential incoming-update processor.
            if self.historical_source_missing(incident) and self.historical_eligible(incident, uid):
                await self.enqueue_historical_forward(context.bot, message, incident, uid)
                return True
            # An administrator's explicit forwarded decision bypasses classify;
            # the execution engine still validates source, membership and rights.
            success = await self.decide(context.bot, incident, "violation", uid,
                                        verdict=Verdict("confirmed", "authorized moderator report"), retry_partial=retry_forward)
            incident = (self.state() or {}).get("incidents", {}).get(incident["id"], incident)
            await self.execution_receipt(context.bot, uid, incident, fresh=bool(success))
            return True
        # Group supervisors do not acquire the ability to approve content just
        # by forwarding it. A confirmed independent detection may act in ENFORCE.
        await message.reply_text("🛡️ OK | مركز الرصد والحماية\n\n📨 تم استلام بلاغك.\n👤 المبلّغ: " + str(user.full_name) + "\n📍 المجموعة: " + self.group_title(cid) + "\n🔍 جارٍ فحص المحتوى والتحقق منه.\nشكرًا لتعاونك في حماية المجموعة.")
        incident.setdefault("forward_reporter_names", {})[str(uid)] = str(user.full_name)
        ids = incident.setdefault("forward_reporter_ids", [])
        if uid not in ids:
            ids.append(uid)
        incident["forward_reporter_id"] = uid
        incident["forward_reporter_name"] = str(user.full_name)
        await self.persist(context.bot, wait_remote=False)
        verdict = await self.classify_forward_report(context.bot, sample, cid)
        if sample.get("attachments"):
            # Preserve the production image-review path. The acknowledgement
            # was already delivered so these bounded calls do not block intake.
            visual_checked = False
            if not semantic_analysis.free_visual_child_hold(sample.get("text", "")):
                try:
                    for ref in media_analysis.file_refs(message)[:1]:
                        remote = await context.bot.get_file(ref["file_id"])
                        if (getattr(remote, "file_size", None) is None or
                                remote.file_size > media_analysis.MAX_DOWNLOAD_BYTES):
                            continue
                        payload = await remote.download_as_bytearray()
                        if len(payload) > media_analysis.MAX_DOWNLOAD_BYTES:
                            continue
                        jpeg = await asyncio.to_thread(media_analysis.prepare_moderation_jpeg, bytes(payload))
                        if not jpeg:
                            continue
                        status, flags = await self.free_ai.scan_image(jpeg, sample.get("text", ""))
                        if status in ("ok", "cached"):
                            visual_checked = True
                            overlay = semantic_analysis.free_visual_overlay(
                                flags, sample.get("text", ""),
                                adaptive.features(sample.get("text", "")),
                                self.knowledge().get("reference_enabled", {}))
                            if overlay and verdict.level != "confirmed":
                                verdict = Verdict(overlay[0], overlay[2])
                except Exception as exc:
                    self.trace("forward_media", cid, result="failed", error=api_failure(exc))
            if not visual_checked and verdict.level == "safe":
                verdict = Verdict("suspect", "forwarded media requires evidence review")
        if verdict.level == "safe":
            await self.decide(context.bot, incident, "safe", 0, verdict=verdict)
            if not incident.get("decision"):
                await message.reply_text("🟠 تعذر تثبيت نتيجة الفحص؛ البلاغ يحتاج مراجعة.")
            return True
        if verdict.level == "confirmed" and self.mode(cid) == "ENFORCE" and self.current_proof(cid, source["message_id"], sample, self.generation) and not self._r2_exempt(source["user_id"]):
            incident["automatic_forward"] = True
            await self.decide(context.bot, incident, "violation", 0, verdict=verdict)
        else:
            incident["review_level"] = "suspect"
            incident["review_reason"] = verdict.reason or "forwarded supervisor report"
            incident["forward_reported_at"] = time.time()
            incident["forward_reporter_id"] = uid
            incident["forward_reporter_name"] = str(user.full_name)
            self.event(cid, source["user_id"], source["message_id"], Verdict("suspect", incident["review_reason"]), "review_only", notify=True, persist=False)
            for event in (self.state() or {}).get("events", []):
                if event.get("incident_id") != incident["id"]:
                    continue
                retried = event.setdefault("forward_notice_retried", {})
                for recipient, attempt in event.get("notice_attempts", {}).items():
                    if attempt in ("pending", "failed_or_uncertain", "not_delivered", "revoked") and not retried.get(recipient):
                        if not (self.notice_group_locks.get(cid) and self.notice_group_locks[cid].locked()):
                            event["notice_attempts"][recipient] = "retryable"
                            retried[recipient] = True
            saved = await self.persist(context.bot, wait_remote=False)
            if not saved:
                await message.reply_text("⚠️ تعذر تثبيت البلاغ محلياً؛ يرجى إعادة التحويل.")
                return True
            self.arm_notice(cid)
        if not incident.get("decision"):
            await message.reply_text("🟠 البلاغ بانتظار المراجعة؛ لم يتأكد تسليم الإشعار بعد.\n📍 المجموعة: " + self.group_title(cid))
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
            rows.append([("◀️ السابق", f"protect:targets:{page - 1}")])
        if (page + 1) * 10 < len(allowed):
            rows.append([("التالي ▶️", f"protect:targets:{page + 1}")])
        rows.append([("إلغاء", "protect:discard")])
        await message.reply_text(
            "اختر المجموعة التي يعتمد لها النموذج. لا حفظ قبل التأكيد.",
            reply_markup=self.markup(rows),
        )
        return True

    async def confirm_sample(self, message, pending):
        cid, sample = pending["chat_id"], pending["sample"]
        await message.reply_text(
            "إرسال المثال لاعتماد الإدارة؟ لن يُستخدم للرصد قبل اعتماد المخولين، ولا عقوبة على صاحبه الأصلي. لم يُفحص محتوى المرفقات في هذا الطلب.\n"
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
