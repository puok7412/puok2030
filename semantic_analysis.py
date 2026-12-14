"""Optional Model2Vec similarity cue for selective human review.

The existing contextual rules and learned knowledge remain authoritative.
This module fails open when the local model is absent and can only elevate a
safe result to review; it never returns a punitive decision.
"""
from __future__ import annotations

import os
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
        or sample.get("media_analysis_status") == "analyzed"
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
        if category == "medical" and {
            "medical_solicitation",
        } <= signals and signals & {"payment", "contact", "bypass"}:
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
        if category == "sexual" and {
            "sexual_solicitation", "request", "body", "contact",
        } <= signals:
            return category
    except Exception:
        return None
    return None
