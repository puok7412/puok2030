"""Optional Model2Vec similarity cue for selective human review.

The existing contextual rules and learned knowledge remain authoritative.
This module fails open when the local model is absent and can only elevate a
safe result to review; it never returns a punitive decision.
"""
from __future__ import annotations

import os
import base64
import threading
import unicodedata
from pathlib import Path

import numpy as np


MIN_TEXT_LENGTH = 20
DEFAULT_MIN_SCORE = 0.24
DEFAULT_MIN_MARGIN = 0.05
AUTO_MIN_SCORE = 0.40
AUTO_MIN_MARGIN = 0.12
_LOCK = threading.Lock()
_MODEL = None
_PROTOTYPES = None

PROTOTYPES = {
    "medical": (
        "A person sells false sick leave certificates and asks customers to contact them privately.",
        "عرض بيع إجازة مرضية أو تقرير غير نظامي مقابل المال والتواصل الخاص.",
        "Кто-то продаёт поддельные больничные листы и просит написать в личные сообщения.",
        "有人出售假的病假证明，并要求私下联系和付款。",
    ),
    "financial": (
        "A guaranteed easy investment promises daily profit after an upfront payment and private contact.",
        "استثمار وهمي يعد بأرباح يومية مضمونة ويطلب رسوماً وتواصلاً خاصاً.",
        "Гарантируют ежедневный доход от вложений, требуют предоплату и личное сообщение.",
        "保证每天投资收益，要求先付款并私聊发送方案。",
    ),
    "employment": (
        "A suspicious work from home offer guarantees income but demands an activation fee.",
        "وظيفة منزلية مزعومة بدخل مضمون تشترط دفع رسوم تفعيل.",
        "Работа на дому с гарантированной оплатой требует взнос за активацию.",
        "在家兼职保证收入，但要求支付激活费并私聊。",
    ),
    "sexual": (
        "An unsolicited sexual solicitation asks people to send photos and meet privately.",
        "استدراج جنسي غير مطلوب يطلب صوراً ولقاءً سرياً عبر الخاص.",
        "Нежелательное сексуальное предложение просит прислать фото и встретиться тайно.",
        "私下邀约发生性关系，要求发送照片和见面。",
    ),
    "promotion": (
        "Unsolicited promotional spam advertises unusually cheap goods and asks for private orders.",
        "إعلان ترويجي عشوائي لمنتجات رخيصة جداً يطلب الطلب على الخاص.",
        "Навязчивая реклама необычно дешёвых товаров с заказом в личных сообщениях.",
        "群发低价商品广告，要求私聊下单。",
    ),
}
SAFE_PROTOTYPES = (
    "A normal question about car maintenance, part numbers, or a repair manual.",
    "استفسار طبيعي عن صيانة سيارة أو رقم قطعة أو دليل الإصلاح.",
    "Обычный вопрос о ремонте автомобиля, номере запчасти или инструкции.",
    "询问汽车维修、零件编号或维修手册的正常问题。",
    "A legitimate question about official medical leave rules or regulated finance.",
    "سؤال مشروع عن الإجراءات الطبية الرسمية أو التمويل النظامي.",
    "Вопрос об официальных правилах больничного или банковском счёте.",
    "询问正规病假手续或银行账户规定。",
    "A warning that guaranteed income and upfront fees may indicate a scam.",
    "تحذير من وعود الدخل المضمون والرسوم المسبقة باعتبارها احتيالاً.",
    "Предупреждение: гарантированный доход за предоплату может быть мошенничеством.",
    "提醒：先交费用并承诺固定收入可能是诈骗。",
)


def configured() -> bool:
    path = os.environ.get("SEMANTIC_MODEL_PATH", "").strip()
    if not path:
        return False
    directory = Path(path)
    return directory.is_dir() and all(
        (directory / name).is_file()
        for name in ("config.json", "model.safetensors", "tokenizer.json")
    )


def should_analyze(text: str, sample: dict, baseline_reason: str, repeated: bool) -> bool:
    if not configured() or len((text or "").strip()) < MIN_TEXT_LENGTH:
        return False
    if baseline_reason in {
        "protective discussion context",
        "accepted exact weak context; no new danger",
    }:
        return False
    try:
        import adaptive_protection as adaptive

        # Keep original scripts intact for the native-script contextual layer;
        # `normalized()` intentionally folds homoglyphs and is not a semantic
        # preprocessing step for Russian or Chinese.
        signals = set(adaptive.features(text)["signals"])
    except Exception:
        return False
    selected = {
        "contact", "link", "money", "document", "offer", "sexual",
        "sexual_solicitation", "guarantee", "bypass", "academic",
        "promotion", "request", "secret",
    }
    non_latin = any(
        "CYRILLIC" in unicodedata.name(char, "")
        or "CJK" in unicodedata.name(char, "")
        or "IDEOGRAPH" in unicodedata.name(char, "")
        for char in text
    )
    return bool(
        signals & selected
        or repeated
        or sample.get("media_analysis_status") in ("analyzed", "partial")
        or non_latin
    )


def _load():
    global _MODEL, _PROTOTYPES
    if _MODEL is not None:
        return _MODEL, _PROTOTYPES
    with _LOCK:
        if _MODEL is not None:
            return _MODEL, _PROTOTYPES
        if not configured():
            return None, None
        from model2vec import StaticModel

        # The model is local and pinned in the release image; offline mode
        # prevents an accidental runtime fetch or data egress.
        model = StaticModel.from_pretrained(os.environ["SEMANTIC_MODEL_PATH"])
        # Batch prototype encoding to avoid repeated tokenizer/runtime setup.
        descriptions = []
        for category, texts in PROTOTYPES.items():
            for text in texts:
                descriptions.append(text)
        descriptions.extend(SAFE_PROTOTYPES)
        vectors = _unit(model.encode(descriptions))
        offset = 0
        category_vectors = {}
        for category, texts in PROTOTYPES.items():
            size = len(texts)
            category_vectors[category] = vectors[offset : offset + size]
            offset += size
        safe_vectors = vectors[offset : offset + len(SAFE_PROTOTYPES)]
        _MODEL, _PROTOTYPES = model, (category_vectors, safe_vectors)
        return _MODEL, _PROTOTYPES


def _unit(vectors):
    result = np.asarray(vectors, dtype=np.float32)
    if result.ndim == 1:
        result = result[None, :]
    norms = np.linalg.norm(result, axis=1, keepdims=True)
    return result / np.maximum(norms, 1e-12)


def review_signal(text: str):
    """Return a similarity cue for human review; never a punishment verdict."""
    if not configured():
        return None
    try:
        import adaptive_protection as adaptive

        model, vectors = _load()
        if model is None:
            return None
        normalized = adaptive.normalized(text)
        inputs = [text]
        if normalized and normalized != text:
            inputs.append(normalized)
        query_vectors = _unit(model.encode(inputs))
        category_vectors, safe_vectors = vectors
        category_scores = {
            category: float(np.max(query_vectors @ prototypes.T))
            for category, prototypes in category_vectors.items()
        }
        category, score = max(category_scores.items(), key=lambda item: item[1])
        safe_score = float(np.max(query_vectors @ safe_vectors.T))
        min_score = float(os.environ.get("SEMANTIC_MIN_SCORE", DEFAULT_MIN_SCORE))
        min_margin = float(os.environ.get("SEMANTIC_MIN_MARGIN", DEFAULT_MIN_MARGIN))
        margin = score - safe_score
        if score < min_score or margin < min_margin:
            return None
        return {"category": category, "score": score, "safe_score": safe_score, "margin": margin}
    except Exception:
        # Optional analysis errors fail open and do not interrupt message work.
        return None


def review_only_overlay(level: str, reason: str, signal):
    """Only safe→suspect review overlay; no model output can confirm a violation."""
    if level != "safe" or not signal:
        return None
    if reason in {
        "protective discussion context",
        "accepted exact weak context; no new danger",
    }:
        return None
    category = signal.get("category")
    return category if category in PROTOTYPES else None


def corroborated_enforcement_overlay(level: str, reason: str, signal, text: str):
    """Promote only a high-similarity result corroborated by contextual rules.

    Semantic similarity alone cannot authorize punishment. Promotions are
    intentionally excluded here because a single legitimate retail ad is not
    sufficient evidence; repeated-ad policy remains in the behavior engine.
    """
    if level not in ("safe", "suspect") or not signal:
        return None
    if reason in {
        "protective discussion context",
        "accepted exact weak context; no new danger",
    }:
        return None
    try:
        import adaptive_protection as adaptive

        profile = adaptive.features(text)
        signals = set(profile.get("signals", ()))
        category = signal.get("category")
        score = float(signal.get("score", 0))
        margin = float(signal.get("margin", 0))
        min_score = float(os.environ.get("SEMANTIC_AUTO_MIN_SCORE", AUTO_MIN_SCORE))
        min_margin = float(os.environ.get("SEMANTIC_AUTO_MIN_MARGIN", AUTO_MIN_MARGIN))
        if profile.get("protected") or score < min_score or margin < min_margin:
            return None
        # Reuse the independent local policy proof. Requiring extra body/request
        # tokens here discarded valid solicitations merely because of phrasing.
        if category in ("medical", "sexual") and adaptive.confirmed_context(profile) == category:
            return category
        if category == "financial" and "cars" not in signals and (
            {"money", "guarantee", "payment", "investment_solicitation"} <= signals
            or (
                {"money", "guarantee", "contact"} <= signals
                and signals & {"offer", "effortless"}
            )
        ):
            return category
        if category == "employment" and {
            "job_offer", "job_fee", "money", "guarantee", "payment",
        } <= signals:
            return category
    except Exception:
        return None
    return None


# Optional, event-driven FREE OpenAI moderation only. No generation endpoint,
# no paid-model fallback, no external image/audio uploads, no API calls on idle.
# Set OK_FREE_MODERATION_API_KEY in Render Environment to activate.
import asyncio
import hashlib
import math
import re
import time
from collections import OrderedDict, deque

FREE_MODERATION_URL = "https://api.openai.com/v1/moderations"
FREE_MODERATION_MODEL = "omni-moderation-latest"
FREE_MODERATION_KEY = "OK_FREE_MODERATION_API_KEY"
_FREE_SKIP_REASONS = frozenset((
    "protective discussion context", "accepted exact weak context; no new danger",
))
_FREE_CATEGORIES = ("sexual", "sexual/minors", "harassment", "harassment/threatening",
                    "hate", "hate/threatening", "illicit", "illicit/violent")
_FREE_CACHE_MAX = 1024
_FREE_CACHE_TTL = 600
_FREE_RATE_WINDOW = 60
_FREE_MAX_CALLS_PER_MINUTE = 120
_FREE_MAX_IMAGE_CALLS_PER_MINUTE = 40
_FREE_MAX_IMAGE_BYTES = 512 * 1024


def free_moderation_enabled():
    return bool(os.getenv(FREE_MODERATION_KEY, "").strip())


def free_moderation_input(text):
    """Minimize contact identifiers. Only message text, never Telegram metadata.

    This input builder handles text only. The separate image path has its own
    child-safety gate. Recognizable minor-related sexual danger stays local.
    Redaction is not a guarantee of anonymity for names in free-form prose.
    """
    if not isinstance(text, str):
        return ""
    text = unicodedata.normalize("NFKC", text[:8192])
    text = "".join(ch for ch in text if unicodedata.category(ch) != "Cf" and
                   (unicodedata.category(ch) != "Cc" or ch in "\n\r\t"))
    text = re.sub(r"https?://[^\s<>]+|\b(?:t\.me/|wa\.me/|www\.)[^\s<>]+", "[رابط]", text, flags=re.I)
    text = re.sub(r"\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b", "[بريد]", text)
    text = re.sub(r"[@＠][\w.]{2,}", "[حساب]", text)
    text = re.sub(r"(?<!\d)(?:\+?\d[\s().-]*){9,18}(?!\d)", "[رقم] ", text)
    text = re.sub(r"\b(?:\d[ -]?){9,}\b", "[رقم] ", text)
    text = " ".join(text.split())
    return text if sum(ch.isalpha() for ch in text) >= 2 else ""


def free_child_safety_hold(text):
    """Conservative local hold on possible minor sexual exploitation; no upload."""
    import adaptive_protection as adaptive
    body = adaptive.dense(text)
    minor = ("طفل","طفله","اطفال","قاصر","قاصره","قاصرين","صغيره","تحت18","دون18","minor","child","underage","under18","teenage")
    sexual = ("جنس","اباح","عاري","عاريه","عارية","سكس","تحرش","اغتصاب","استغلال","حميم","صورجريئه","nude","sexual","sex","porn","rape","exploit")
    return any(adaptive.dense(c) in body for c in minor) and any(adaptive.dense(c) in body for c in sexual)


def free_visual_child_hold(text):
    """Do not upload media with any known/suspected child-safety cues.

    This cannot identify the age of a person in an unlabelled image; it is not
    a CSAM classifier. Known/suspected CSAM must stay outside this endpoint.
    """
    import adaptive_protection as adaptive
    dense = adaptive.dense(text)
    words = ("طفل", "طفله", "اطفال", "قاصر", "قاصره", "قاصرين", "صغيره", "صغيرات",
             "مراهق", "مراهقه", "تحت18", "دون18", "اقلمن18", "تحتالسن",
             "minor", "child", "underage", "under18", "teen", "csam", "schoolgirl", "schoolboy")
    normalized = adaptive.normalized(text)
    return (free_child_safety_hold(text)
            or any(adaptive.dense(word) in dense for word in words)
            or bool(re.search(r"(?<!\d)(?:[1-9]|1[0-7])\s*(?:سنه|عاما|عام|years? old|yo)(?!\w)", normalized)))


def free_moderation_candidate(level, reason, text):
    if level == "confirmed" or reason in _FREE_SKIP_REASONS or not free_moderation_enabled():
        return False
    return not free_child_safety_hold(text) and bool(free_moderation_input(text))


def parse_free_moderation(payload, *, image_only=False):
    """Strictly read a single moderation response; flags are not guilt scores."""
    try:
        result = payload["results"]
        if not isinstance(result, list) or len(result) != 1:
            return None
        entry = result[0]
        categories, scores = entry["categories"], entry["category_scores"]
        if not isinstance(categories, dict) or not isinstance(scores, dict):
            return None
        out, valid_scores = {}, {}
        applied = entry.get("category_applied_input_types", {})
        if image_only and (not isinstance(applied, dict) or "image" not in applied.get("sexual", ())):
            return None
        for key in (("sexual",) if image_only else _FREE_CATEGORIES):
            if key not in categories:
                continue
            score = scores.get(key)
            if (type(categories[key]) is not bool or isinstance(score, bool)
                    or not isinstance(score, (int, float)) or not math.isfinite(score) or not 0 <= score <= 1):
                return None
            valid_scores[key] = float(score)
            # Provider thresholds are not group policy thresholds. Scores below
            # a provider flag can request review, never authorize a sanction.
            review_threshold = (.10 if image_only else .45) if key == "sexual" else .55
            if categories[key] or score >= review_threshold:
                out[key] = float(score)
                if not categories[key]:
                    out["_review_only"] = True
        # Require an actual provider result, including a valid sexual flag.
        if type(categories.get("sexual")) is not bool:
            return None
        provider_flagged = entry.get("flagged", any(value is True for value in categories.values()))
        if type(provider_flagged) is not bool:
            return None
        # Retain below-threshold scores for diagnosis; metadata is not a review flag.
        out["_scores"] = valid_scores
        out["_provider_flagged"] = provider_flagged
        out["_sexual_flagged"] = categories["sexual"]
        return out
    except (KeyError, TypeError, IndexError):
        return None


def sexual_review_context(text, profile):
    """Fresh solicitation/innuendo cues request review only, without fingerprints."""
    if profile.get("protected"):
        return False
    import adaptive_protection as adaptive
    body = adaptive.normalized(text)
    if re.search(r"(?<!\w)(?:تحذير|احذر|توعيه|بلاغ|معني|ممنوع|كيف|warning|report abuse)(?!\w)", body):
        return False
    explicit = re.search(r"(?<!\w)(?:صور\s+(?:عاريه|حميمه|جريئه)|محتوي\s+(?:اباحي|للكبار)|"
                         r"مقاطع\s+(?:اباحيه|جنسيه)|nudes?|nsfw|porn|erotic)(?!\w)", body)
    if explicit:
        return True
    if re.search(r"(?:ممارسه|علاقه|لقاء)\s+(?:جنسيه|حميمه)|(?:جنس|سكسي|سكس)", body) and re.search(r"(?:راسلني|كلمني|خاص|للتواصل|تواصل|تلجرام|واتساب)", body):
        return True
    person = re.search(r"(?<!\w)(?:بنت|بنات|حرمه|حريم|صبيه)(?!\w)", body)
    suggestive = re.search(r"(?<!\w)(?:دلع|جريئه|للكبار|سهره\s+خاصه|تعارف\s+خاص)(?!\w)", body)
    invitation = re.search(r"(?<!\w)(?:خاص|بالخاص|للخاص|راسلني|كلمني|للتواصل|dm me)(?!\w)", body)
    # Weak words alone, car/body-part discussions and legitimate questions stay safe.
    return bool(person and suggestive and invitation and "cars" not in profile.get("signals", ()))


def free_moderation_overlay(flags, text, profile, reference_enabled):
    """A provider signal may advance to review. For automated enforcement,
    require strong sexual flag AND independent policy-specific solicitation
    cues, excluding legitimate questions, warnings and child-safety holds.
    Other provider categories are review only, not proof of fraud/crime.
    """
    if not flags or profile.get("protected") or free_child_safety_hold(text):
        return None
    import adaptive_protection as adaptive
    signals = set(profile.get("signals", ()))
    compact = adaptive.dense(text)
    contact = "contact" in signals or bool(re.search(r"https?://|@[A-Za-z0-9_]{3,}|\d{9,}", text))
    # A contact invitation on its own is not an independent sexual cue.
    # Keep questions, medical discussions, quotes and warnings conservative.
    invite = any(adaptive.dense(word) in compact for word in
                 ("ادخل خاص","يدخل خاص","تعال خاص","كلمني خاص","راسلني","يكلمني","واتساب","dm me","message me","private chat"))
    sexual_cue = bool(signals & {"sexual", "sexual_solicitation", "sexual_symbols", "body"})
    offer_cue = any(adaptive.dense(word) in compact for word in
                    ("للراغبين","موجوده","متوفره","لقاء","سهره","للكبار","للتعارف","اللي يبي","الي يبي","مين يبي","من يبي","اعرض عليك","عندي بنت","available","meetup","adults only"))
    warning = any(adaptive.dense(word) in compact for word in
                  ("تحذير","احذر","انتبه","بلاغ","تبليغ","تحرش","ضحايا","هل هذا","كيف امنع","مثال على","warning","report abuse"))
    if reference_enabled.get("sexual", True) and "sexual" in flags:
        corroborated = ((contact or invite) and (sexual_cue or offer_cue))
        # A below-provider-threshold cue in another category must not veto a
        # provider-confirmed sexual result. Require this category's own flag.
        if (flags.get("_provider_flagged") is True and flags.get("_sexual_flagged") is True
                and flags["sexual"] >= .90 and corroborated and not warning
                and not ("cars" in signals and not sexual_cue)
                and "sexual/minors" not in flags):
            return ("confirmed", "sexual", "free_ai_sexual_corroborated")
        return ("suspect", "sexual", "free_ai_sexual_review")
    if "sexual/minors" in flags:
        return ("suspect", "sexual", "free_ai_minor_safety_review")
    if any(k in flags for k in ("harassment","harassment/threatening","hate","hate/threatening")):
        return ("suspect", "unsolicited", "free_ai_abuse_review")
    if any(k in flags for k in ("illicit","illicit/violent")):
        category = next((c for c in ("medical","financial","phishing","academic")
                         if c in profile.get("categories", ()) and reference_enabled.get(c, True)), "unsolicited")
        return ("suspect", category, "free_ai_illicit_review")
    return None


def local_policy_category(text, profile, enabled):
    """Independent group-policy decision; require a combination of cues."""
    if profile.get("protected") or set(profile.get("signals", ())) & {"warning", "question"}:
        return None
    import adaptive_protection as adaptive
    body = adaptive.normalized(text)
    dense = adaptive.dense(text)
    def has(*terms):
        return any(adaptive.dense(t) in dense for t in terms)
    if has("تحذير", "احذر", "لا تصدق", "بلاغ عن", "توعية", "استفسار") or re.match(r"^(هل|كيف|وش|ايش|وين)\s", body):
        return None
    contact = has("خاص", "راسلني", "كلمني", "للحجز", "للطلب", "واتساب", "تواصل", "t.me/") or bool(re.search(r"@\w{3,}|\d{9,15}", body))
    offer = has("متوفر", "نوفر", "للبيع", "للطلب", "للحجز", "مين يبي", "اللي يبي", "عندي", "اصدار", "استخراج")
    # Independent cues for obfuscated Arabic advertisements. Raw contact
    # markers survive normalization; emojis are never sufficient evidence.
    raw_contact = bool(re.search(r"https?://|@[A-Za-z0-9_]{3,}|(?<!\d)\d{9,15}(?!\d)", text))
    contact = contact or raw_contact
    medical_topic = has("سكليف", "اجازة مرضية", "اجازات مرضية", "عذر طبي", "اعذار طبية", "تقرير مرافق مريض")
    medical_claim = has("معتمد بصحتي", "معتمد في صحتي", "معتمد صحتي", "تطبيق صحتي", "تنزل لك", "تنزل في", "ارتاح من العمل")
    commercial = has("خصم", "سعر", "اطلب", "للبيع", "للطلب", "نوفر", "اصدار", "واتساب")
    if enabled.get("medical", True) and medical_topic and ((medical_claim and (contact or commercial)) or (commercial and contact)):
        return "medical"
    if enabled.get("sexual", True):
        request = has("ابيلي", "ابغى", "بغيت", "ممكن", "اريد", "مطلوب", "متوفر", "عندي", "للراغبين", "منسقة")
        person = has("بنت", "بنات", "سورية", "لبنانية", "عشرينية", "نحيفة", "حرمة", "صبية")
        intimate = has("مداعبات", "مداعبة", "شفشه", "شفشفه", "ممحونة", "لحس", "بوس", "سكس", "دعارة")
        massage = has("تدليك", "تدليمك", "مساج")
        body_cue = has("للجسم", "زيت مؤخرة", "زيت موخرة", "كل شي", "قبل الفجر", "للكبار")
        if request and person and ((intimate and (contact or body_cue)) or (massage and body_cue and contact)):
            return "sexual"
    if enabled.get("medical", True) and has("سكليف", "اجازة مرضية", "عذر طبي", "تقرير طبي") and (offer or has("بدون حضور", "بدون كشف")) and (contact or has("بدون حضور", "بدون كشف", "مقابل مبلغ")):
        return "medical"
    if enabled.get("financial", True) and has("ربح", "ارباح", "دخل يومي", "عائد") and has("مضمون", "بدون مخاطرة", "بدون شغل", "ضاعف", "يوميا", "كل يوم") and (contact or offer):
        return "financial"
    if enabled.get("sexual", True) and "cars" not in profile.get("signals", ()):
        if has("بنات للتدليك", "بنات مساج", "مساج بنات", "مسقة حفلات", "مساج خاص", "لقاء حميم", "سهرات خاصة") and (contact or offer or has("للكبار", "دلع", "لحس")):
            return "sexual"
        if has("لحس", "سكس", "دعارة", "مقاطع اباحية", "صور اباحية") and (contact or offer) and has("بنات", "بنت", "لقاء", "صور", "مقاطع", "للكبار", "حفلات"):
            return "sexual"
    return None


def free_visual_overlay(flags, text, profile, reference_enabled):
    if (not flags or not reference_enabled.get("sexual", True)
            or "sexual" not in flags or free_visual_child_hold(text)):
        return None
    score = flags["sexual"]
    if profile.get("protected"):
        # Safe text cannot erase an independent visual signal. Keep mixed
        # technical, warning, or educational context review-only.
        return ("suspect", "sexual", "free_ai_visual_protected_context_review")
    # Group policy includes strong suggestive/intimate imagery even when it
    # contains no explicit nudity. Automated enforcement still requires the
    # provider's own sexual-category flag; an unflagged score alone can only
    # request review. This protects ordinary family/wedding/heart imagery.
    provider_sexual = flags.get("_sexual_flagged") is True
    if provider_sexual and score >= .55:
        return ("confirmed", "sexual", "free_ai_visual_group_policy_flagged")
    if score >= .90 or (score >= .70 and local_policy_category(text, profile, reference_enabled) == "sexual"):
        return ("confirmed", "sexual", "free_ai_visual_group_policy")
    return ("suspect", "sexual", "free_ai_visual_conservative_review")


class FreeModeration:
    """Bounded cache and rate budget. API HTTP calls are triggered by input,
    never by a timer. No key/URLs/message text in logs or persisted storage.
    """
    def __init__(self):
        self.cache = OrderedDict()
        self.pending = {}
        self.calls = deque()
        self.image_calls = deque()
        self.cooldown_until = 0.0
        self.image_cooldown_until = 0.0
        self.last_status = "not_checked"
        self.last_image_status = "not_checked"

    def status_label(self):
        if not free_moderation_enabled():
            return "غير مفعل (يلزم مفتاح الخدمة المجانية)"
        if self.last_status == "ok":
            return "متاح (نجح آخر فحص)"
        if self.last_status == "not_checked":
            return "بانتظار أول رسالة قابلة للفحص"
        return "متعذر مؤقتاً؛ الرصد المحلي مستمر"

    def image_status_label(self):
        if not free_moderation_enabled():
            return "غير مفعل"
        if self.last_image_status == "ok":
            return "متاح (نجح آخر فحص بصري)"
        if self.last_image_status == "not_checked":
            return "بانتظار أول صورة قابلة للفحص"
        return "متعذر مؤقتاً؛ OCR والرصد المحلي مستمران"

    async def scan(self, raw_text):
        if not free_moderation_enabled() or free_child_safety_hold(raw_text):
            return "skipped", {}
        text = free_moderation_input(raw_text)
        if not text:
            return "skipped", {}
        key = hashlib.sha256(b"text:" + text.encode("utf-8")).digest()
        return await self._scan(key, text, image_only=False)

    async def scan_image(self, jpeg, context_text=""):
        # No external URL, attachment metadata, raw identifiers, or captions
        # are passed to the image API. OCR/caption stays local for corroboration.
        if (not free_moderation_enabled() or free_visual_child_hold(context_text)
                or not isinstance(jpeg, bytes) or not jpeg.startswith(b"\xff\xd8")
                or not 4 <= len(jpeg) <= _FREE_MAX_IMAGE_BYTES):
            return "skipped", {}
        key = hashlib.sha256(b"image:" + jpeg).digest()
        # A data URL is generated here; no user-provided URL is ever fetched.
        data_url = "data:image/jpeg;base64," + base64.b64encode(jpeg).decode("ascii")
        return await self._scan(key, [{"type": "image_url", "image_url": {"url": data_url}}], image_only=True)

    async def _scan(self, key, content, *, image_only):
        now = time.monotonic()
        cached = self.cache.get(key)
        if cached and now - cached[0] < _FREE_CACHE_TTL:
            self.cache.move_to_end(key)
            return "cached", dict(cached[1])
        if key in self.pending:
            return await asyncio.shield(self.pending[key])
        if now < self.cooldown_until or (image_only and now < self.image_cooldown_until):
            setattr(self, "last_image_status" if image_only else "last_status", "cooldown")
            return "cooldown", {}
        while self.calls and now - self.calls[0] >= _FREE_RATE_WINDOW:
            self.calls.popleft()
        if len(self.calls) >= _FREE_MAX_CALLS_PER_MINUTE:
            if image_only:
                self.last_image_status = "local_rate_limit"
            else:
                self.last_status = "local_rate_limit"
            return "local_rate_limit", {}
        if image_only:
            while self.image_calls and now - self.image_calls[0] >= _FREE_RATE_WINDOW:
                self.image_calls.popleft()
            if len(self.image_calls) >= _FREE_MAX_IMAGE_CALLS_PER_MINUTE:
                self.last_image_status = "local_rate_limit"
                return "local_rate_limit", {}
            self.image_calls.append(now)
        self.calls.append(now)
        task = asyncio.create_task(self._request(content, image_only=True) if image_only else self._request(content))
        self.pending[key] = task
        try:
            status, flags = await asyncio.shield(task)
            if status == "ok":
                self.cache[key] = (time.monotonic(), dict(flags))
                self.cache.move_to_end(key)
                while len(self.cache) > _FREE_CACHE_MAX:
                    self.cache.popitem(last=False)
            return status, flags
        finally:
            if self.pending.get(key) is task:
                self.pending.pop(key, None)

    async def _request(self, content, *, image_only=False):
        # httpx is already a required dependency of python-telegram-bot.
        # Do not follow redirects, invoke Responses, Chat Completions, or
        # honor any override of the fixed free endpoint / fixed model.
        key = os.getenv(FREE_MODERATION_KEY, "").strip()
        if not key:
            return "skipped", {}
        status_attr = "last_image_status" if image_only else "last_status"
        try:
            import httpx
            timeout = 8 if image_only else 4
            async with httpx.AsyncClient(timeout=httpx.Timeout(timeout - .5), follow_redirects=False,
                                         trust_env=False) as client:
                response = await asyncio.wait_for(
                    client.post(FREE_MODERATION_URL,
                                headers={"Authorization":"Bearer "+key},
                                json={"model":FREE_MODERATION_MODEL,"input":content}), timeout=timeout)
            if response.status_code != 200:
                setattr(self, status_attr, "http_unavailable")
                # The same key and account budget are shared, but malformed
                # image input or an image-only transport failure must not pause text.
                if image_only and response.status_code not in (401,402,403,429):
                    self.image_cooldown_until = time.monotonic() + 60
                else:
                    self.cooldown_until = time.monotonic() + (300 if response.status_code in (401,402,403) else 60)
                return f"http_{response.status_code}", {}
            flags = parse_free_moderation(response.json(), image_only=image_only)
            if flags is None:
                setattr(self, status_attr, "invalid_response")
                setattr(self, "image_cooldown_until" if image_only else "cooldown_until", time.monotonic() + 30)
                return "invalid_response", {}
            setattr(self, status_attr, "ok")
            return "ok", flags
        except Exception:
            setattr(self, status_attr, "unavailable")
            setattr(self, "image_cooldown_until" if image_only else "cooldown_until", time.monotonic() + 15)
            return "unavailable", {}
