"""Local, bounded contextual features and review learning. No I/O or punishment.

This is a transparent rule/profile system, not a semantic language model.
Legacy message fingerprints are deliberately computed elsewhere without change.
"""

from collections import deque
from functools import lru_cache
import hashlib
import math
import re
import unicodedata

VERSION = 1
TITLE = "🛡️ نظام حماية المجموعات | OK"
REFERENCE = {
    "money": (
        "دخل",
        "ارباح",
        "استثمار",
        "استثمر",
        "فلوس",
        "راتب",
        "ربح",
        "income",
        "profit",
        "investment",
        "تداول",
    ),
    "document": (
        "اجازه مرضيه",
        "اجازات مرضيه",
        "سكليف",
        "سكليفات",
        "عذر طبي",
        "تقرير طبي",
        "تقارير طبيه",
        "مرضيات",
        "sickleave",
    ),
    "academic": (
        "شهاده جامعيه",
        "شهادات",
        "ابحاث",
        "بحث تخرج",
        "رسائل ماجستير",
        "واجبات",
        "اختبارات",
        "دبلوم",
    ),
    "sexual": (
        "اباحي",
        "سكس",
        "جنس",
        "نيك",
        "ساخن",
        "متعه",
        "sex",
        "nude",
        "porn",
        "علاقه حميمه",
    ),
    "body": ("مربربه", "سمينه", "جميله", "بيضاء", "صدري", "مثيره", "دبدوبه"),
    "offer": (
        "نوفر",
        "نطلع",
        "اصدار",
        "استخراج",
        "للبيع",
        "بيع",
        "متوفر",
        "خدمه",
        "اعمل لك",
        "اسوي لك",
        "انجز",
        "عرض",
        "اطلب",
        "نجهز",
        "توصيل",
        "اشتراك",
        "فرصه",
        "تعال",
        "احصل",
    ),
    "contact": (
        "خاص",
        "راسل",
        "كلمني",
        "يكلمني",
        "تواصل",
        "واتس",
        "انبوكس",
        "dm",
        "whatsapp",
        "inbox",
        "للتعارف",
    ),
    "guarantee": (
        "مضمون",
        "مضمونه",
        "بدون مخاطر",
        "دبل",
        "ضعف راس",
        "مكسب ثابت",
        "ربح يومي",
        "ارباح يوميه",
        "guaranteed",
        "يومي",
    ),
    "effortless": (
        "من بيتك",
        "بدون مجهود",
        "وانت جالس",
        "من الجوال",
        "بدون خبره",
        "بس حول",
        "ارسل المبلغ",
    ),
    "bypass": (
        "بدون فحص",
        "بلا فحص",
        "بدون حضور",
        "من غير كشف",
        "بدون مراجعه",
        "دون مراجعه",
        "مزور",
        "تزوير",
        "باثر رجعي",
        "نضمن النجاح",
        "نيابه عنك",
        "حل الاختبار",
        "درجات مضمونه",
    ),
    "secret": (
        "رمز التحقق",
        "رمز الدخول",
        "كلمه المرور",
        "بيانات بطاقتك",
        "رقم البطاقه",
        "otp",
        "password",
        "cvv",
    ),
    "request": (
        "ارسل",
        "ادخل",
        "حدث",
        "عطيني",
        "اعطني",
        "اضغط",
        "سجل",
        "تفعيل",
        "حسابك بيتقفل",
        "فزت",
    ),
    "cars": (
        "سياره",
        "سيارات",
        "صيانه",
        "قطع غيار",
        "فرامل",
        "مكينه",
        "قير",
        "ورشه",
        "كفرات",
        "تمويل",
        "تامين",
        "اقساط",
        "سيارتي",
        "كامري",
        "كورولا",
        "زيت",
        "car",
        "insurance",
    ),
    "warning": (
        "احذر",
        "احذروا",
        "تحذير",
        "لا ترسل",
        "لاترسل",
        "لا تتواصل",
        "رساله احتياليه",
        "نصاب",
        "نصب",
        "تجنب",
        "لا تعطي",
        "لا تضغط",
    ),
    "question": (
        "كيف",
        "هل",
        "استفسار",
        "وش رايكم",
        "مين يعرف",
        "احتاج مساعده",
        "افيدوني",
        "ما حكم",
    ),
    "legitimate": (
        "بعد فحص",
        "بعد مراجعه",
        "زياره الطبيب",
        "مستشفى",
        "عياده",
        "شرح",
        "تعلم",
        "ترجمه",
        "جامعه",
        "منصه صحتي",
        "تجربتي",
        "اشرح",
        "توعيه",
    ),
}
CATEGORIES = {
    "financial": "احتيال مالي أو استدراج استثماري",
    "medical": "إعلان وثائق أو إجازات مرضية",
    "sexual": "استدراج جنسي أو محتوى إباحي",
    "academic": "اشتباه احتيال أكاديمي",
    "phishing": "اشتباه تصيد وطلب بيانات حساسة",
    "unsolicited": "إعلان متكرر أو أسلوب مستحدث",
}
_AR = str.maketrans("أإآٱىؤئةکیکل", "اااايويهكيكل")
_HOMO = str.maketrans("аАеЕоОсСрРхХіІ", "aaeeooccppxxii")
_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")
_ARABIZI = dict(zip("2356789", "ءعخطحقص"))
_MIXED = str.maketrans("aieobtmhksrdnfly", "اييوبتمهكسردنفلي")


@lru_cache(maxsize=256)
def normalized(text):
    text = (
        unicodedata.normalize("NFKC", text[:8192])
        .translate(_AR)
        .translate(_HOMO)
        .translate(_DIGITS)
        .lower()
    )
    text = "".join(
        c for c in text if unicodedata.category(c)[0] not in ("M", "C") and c != "ـ"
    )
    text = re.sub(
        r"(?<=[a-z\u0621-\u064a])[2356789](?=[a-z\u0621-\u064a])",
        lambda m: _ARABIZI[m[0]],
        text,
    )

    def mixed(match):
        word = match[0]
        return word.translate(_MIXED) if re.search(r"[\u0621-\u064a]", word) else word

    text = re.sub(r"[a-z\u0621-\u064a]+", mixed, text)
    text = re.sub(r"(.)\1{2,}", r"\1", text)
    return " ".join(re.sub(r"[^\w\s]", " ", text).split())


def dense(text):
    return re.sub(r"(.)\1+", r"\1", normalized(text).replace(" ", ""))


COMPILED = {
    name: tuple(dense(word) for word in words) for name, words in REFERENCE.items()
}


@lru_cache(maxsize=4096)
def one_edit(a, b):
    if abs(len(a) - len(b)) > 1 or min(len(a), len(b)) < 5:
        return False
    if len(a) == len(b):
        return sum(x != y for x, y in zip(a, b)) <= 1
    short, long = sorted((a, b), key=len)
    i = 0
    while i < len(short) and short[i] == long[i]:
        i += 1
    return short[i:] == long[i + 1 :]


def features(text):
    cleaned = normalized(text)
    compacted = dense(text)
    tokens = {token[:32] for token in cleaned.split()[:128] if len(token) >= 3}
    signals = {
        name
        for name, phrases in COMPILED.items()
        if name != "question"
        if any(phrase in compacted for phrase in phrases)
    }
    if any(
        re.search(r"(?<!\w)" + re.escape(normalized(phrase)) + r"(?!\w)", cleaned)
        for phrase in REFERENCE["question"]
    ):
        signals.add("question")
    for name in ("money", "document", "academic", "sexual", "bypass"):
        if name not in signals and any(
            one_edit(token, anchor)
            for token in tokens
            for anchor in COMPILED[name]
            if 5 <= len(anchor) <= 20
        ):
            signals.add(name)
    if re.search(r"https?\s*[:：]|www\.|t\s*\.\s*me/|[@＠]\s*[a-z0-9_]", text, re.I):
        signals.add("link")
    if sum(symbol in text for symbol in ("🍆", "🍑", "💦", "🔞")) >= 2:
        signals.add("sexual_symbols")
    protective = any(
        dense(term) in compacted
        for term in (
            "احذر",
            "تحذير",
            "لا ترسل",
            "لا تتواصل",
            "لا تعطي",
            "لا تضغط",
            "رسالة احتيالية",
            "ممنوع",
            "توعية",
        )
    )
    protected = protective or (
        "question" in signals and not signals & {"request", "offer", "contact", "link"}
    )
    categories = set()
    contact = bool(signals & {"contact", "link"})
    if (
        "money" in signals
        and contact
        and bool(signals & {"guarantee", "effortless", "offer"})
    ):
        categories.add("financial")
    if "document" in signals and (
        ("bypass" in signals and contact) or ("offer" in signals and contact)
    ):
        categories.add("medical")
    if (
        "academic" in signals
        and "offer" in signals
        and ("bypass" in signals or contact)
    ):
        categories.add("academic")
    if contact and (
        ("sexual" in signals and bool(signals & {"body", "offer", "sexual_symbols"}))
        or ("body" in signals and "sexual_symbols" in signals)
    ):
        categories.add("sexual")
    if (
        "secret" in signals
        and "request" in signals
        and (contact or "guarantee" in signals)
    ):
        categories.add("phishing")
    # Legitimate discussions suppress weak promotion, never a new high-risk cue.
    strong = (
        bool(signals & {"bypass", "secret"})
        or "sexual" in categories
        or {"money", "guarantee"} <= signals
    )
    if (
        protected
        or ("cars" in signals and not strong)
        or ("legitimate" in signals and not strong)
    ):
        categories.clear()
    return {
        "signals": sorted(signals),
        "categories": sorted(categories),
        "tokens": sorted(tokens),
        "protected": protected,
        "strong": strong,
    }


def profile_key(sample, polarity):
    return hashlib.sha256(
        (polarity + ":" + sample["exact_fingerprint"]).encode()
    ).hexdigest()[:20]


def learned_review(profile, entries):
    signals, tokens = set(profile["signals"]), set(profile["tokens"])
    for entry in entries.values():
        if (
            not entry.get("enabled")
            or entry.get("polarity") != "violation"
            or entry.get("level") not in ("acquired", "reference")
        ):
            continue
        previous = entry.get("profile", {})
        expected = set(previous.get("signals", [])) - {
            "question",
            "warning",
            "cars",
            "legitimate",
        }
        if (
            len(signals & expected) >= 3
            and len(tokens & set(previous.get("tokens", []))) >= 2
            and signals & {"contact", "link"}
        ):
            return entry["category"] or "unsolicited"
    return ""


def learned_confirmed(profile, entries):
    """Return (category, model) only when two distinct human cases agree.

    This is a bounded rule, not a probability score. An exact learned fingerprint
    is handled separately; variants need strong contextual features and two
    independently reviewed, distinct examples in the same abuse category.
    """
    if profile.get("protected") or not profile.get("strong"):
        return None
    signals = set(profile.get("signals", ()))
    for category in profile.get("categories", ()):
        matches = []
        for entry in entries.values():
            if (
                not isinstance(entry, dict)
                or entry.get("enabled") is not True
                or entry.get("polarity") != "violation"
                or entry.get("level") not in ("acquired", "reference")
                or entry.get("category") != category
            ):
                continue
            previous = entry.get("profile", {})
            overlap = signals & set(previous.get("signals", ()))
            if _strong_category_context(category, overlap):
                matches.append(entry)
        fingerprints = {entry.get("fingerprint") for entry in matches} - {None}
        incidents = {entry.get("source_incident") for entry in matches} - {None}
        if len(fingerprints) >= 2 and len(incidents) >= 2:
            model = next(
                (entry.get("model") for entry in matches if entry.get("model")), ""
            )
            return category, model
    return None


def _strong_category_context(category, signals):
    required = {
        "financial": ({"contact", "money"}, {"guarantee", "effortless", "offer"}),
        "medical": ({"contact", "document"}, {"bypass", "offer"}),
        "sexual": ({"contact", "sexual"}, {"body", "sexual_symbols", "offer"}),
        "academic": ({"academic", "offer"}, {"bypass", "contact"}),
        "phishing": ({"secret", "request"}, {"contact", "guarantee"}),
    }.get(category)
    return bool(
        required
        and required[0] <= signals
        and signals & required[1]
    )


def positive_match(sample, profile, entries):
    # Exact accepted text may suppress weak review only; it is not an allow rule.
    return not profile["strong"] and any(
        entry.get("enabled")
        and entry.get("polarity") == "safe"
        and entry.get("fingerprint") == sample["exact_fingerprint"]
        and entry.get("profile", {}).get("signals") == profile["signals"]
        for entry in entries.values()
    )


class Measurements:
    def __init__(self):
        self.samples = {}

    def add(self, stage, milliseconds):
        self.samples.setdefault(stage, deque(maxlen=512)).append(max(0.0, milliseconds))

    def report(self):
        result = {}
        for stage, samples in self.samples.items():
            ordered = sorted(samples)
            result[stage] = {
                "samples": len(ordered),
                "p50_ms": ordered[max(0, math.ceil(len(ordered) * 0.50) - 1)],
                "p95_ms": ordered[max(0, math.ceil(len(ordered) * 0.95) - 1)],
                "max_ms": max(ordered),
            }
        return result
