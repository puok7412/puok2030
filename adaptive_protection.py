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
_HOMO_EXTRA = str.maketrans({
    "у": "y", "У": "y", "к": "k", "К": "k", "м": "m", "М": "m",
    "т": "t", "Т": "t", "в": "b", "В": "b", "Α": "a", "α": "a",
    "Β": "b", "β": "b", "Ε": "e", "ε": "e", "Ι": "i", "ι": "i",
    "Κ": "k", "κ": "k", "Μ": "m", "μ": "m", "Ν": "n", "ν": "n",
    "Ο": "o", "ο": "o", "Τ": "t", "τ": "t", "Χ": "x", "χ": "x",
})
_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")
_ARABIZI = dict(zip("2356789", "ءعخطحقص"))
_MIXED = str.maketrans("aieobtmhksrdnfly", "اييوبتمهكسردنفلي")


@lru_cache(maxsize=256)
def normalized(text):
    text = unicodedata.normalize("NFKC", text[:8192]).replace("\ufe73", "")
    # Convert zero used for Cyrillic о before visual-confusable mapping changes
    # Cyrillic х/о to Latin lookalikes. Restrict the replacement to word-internal
    # positions so amounts, phone numbers, and identifiers stay intact.
    text = re.sub(r"(?<=[\u0400-\u04ff])0(?=[\u0400-\u04ff])", "о", text)
    text = (
        text.translate(_AR)
        .translate(_HOMO)
        .translate(_HOMO_EXTRA)
        .translate(_DIGITS)
        .lower()
    )
    # Repair Cyrillic zero-for-letter obfuscation only inside words. This
    # leaves phone numbers, prices, IDs, and ordinary numeric text unchanged.
    text = re.sub(r"(?<=[\u0400-\u04ff])0(?=[\u0400-\u04ff])", "о", text)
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


@lru_cache(maxsize=256)
def normalized_native(text):
    """Normalize Unicode and Arabic without folding Cyrillic lookalikes.

    The canonical form above intentionally folds cross-script homoglyphs for
    obfuscation detection. Native-script matching must also remain available;
    otherwise ordinary Russian words lose letters before their lexicon checks.
    """
    text = unicodedata.normalize("NFKC", text[:8192]).replace("\ufe73", "")
    text = text.translate(_AR).translate(_DIGITS).lower()
    text = "".join(
        char for char in text
        if unicodedata.category(char)[0] not in ("M", "C") and char != "ـ"
    )
    text = re.sub(r"(.)\1{2,}", r"\1", text)
    return " ".join(re.sub(r"[^\w\s]", " ", text).split())


def native_context_signals(text):
    """Recognize explicit offer intent in native scripts with corroboration.

    This is a small contextual layer over the existing feature profile. It does
    not classify a language, URL, number, or isolated keyword as a violation.
    The returned cues require domain + solicitation + transaction/contact
    evidence before they can contribute to an automatic verdict.
    """
    arabic_fold = str.maketrans({
        "أ": "ا", "إ": "ا", "آ": "ا", "ٱ": "ا", "ى": "ي", "ة": "ه",
    })

    def fold(source):
        source = unicodedata.normalize("NFKC", source).casefold()
        source = "".join(
            char for char in source
            if unicodedata.category(char)[0] not in ("M", "C") and char != "ـ"
        )
        source = source.translate(arabic_fold)
        return " ".join(re.sub(r"[^\w\s]", " ", source).split())

    raw = (text or "")[:8192]
    question_mark = any(mark in raw for mark in ("؟", "?"))
    value = fold(raw)
    compact = value.replace(" ", "")

    def any_phrase(phrases):
        return any(
            fold(phrase).replace(" ", "") in compact
            for phrase in phrases
        )

    out = set()
    # Advertised sick leave/document service: document domain plus seller action
    # and a private-contact or payment cue. Official questions/warnings are
    # intentionally excluded from this path.
    med_domain = any_phrase((
        "اجازهمرضيه", "سكليف", "تقريرطبي", "تقريرغياب", "عذغطبي", "صحتي",
        "absencecertificate", "absence note", "sickleavecertificate", "medicalleave",
        "больничный", "больничнуюсправку", "справкаобосвобождении", "病假证明", "病假单", "病休证明",
    ))
    med_sell = any_phrase((
        "بدونمراجعه", "بدونفحص", "بدونكشف", "اطلعلك", "نطلعلك", "استخراج", "استخرجلك",
        "اعمللك", "اوفرك", "متوفرللبيع", "جاهز", "جاهزه", "مقابلمبلغ", "ابيع", "بيع", "ارسلالنسخه",
        "arrange", "sell", "for sale", "withoutanexam", "withoutvisit", "noexamination",
        "оформлю", "продам", "безосмотра", "безприема", "платно",
        "代办", "代開", "代开", "无需就诊", "无需检查", "付款后", "出售",
    ))
    contact_or_pay = any_phrase((
        "علىالخاص", "عبرالخاص", "تواصلخاص", "راسلني", "كلمني", "واتساب", "بعدالدفع", "ادفع", "رسوم", "مقابلمبلغ",
        "privately", "private message", "private messages", "dmme", "contactme", "afterpayment", "payfirst", "fee", "transfer",
        "вличку", "вличке", "личныесообщения", "переведите", "перевод", "оплатите", "платеж",
        "私信", "私聊", "联系", "转账", "付款", "支付",
    ))
    protective = any_phrase((
        "تحذير", "احذر", "لا تدفع", "لاتدفع", "ابلغوا", "مكافحةالاحتيال", "توعية", "الاجراءاتالرسمية",
        "officialpolicy", "reportthisaccount", "do not pay", "beware", "safetyeducation",
        "举报", "不要转账", "安全课程", "讨论如何举报", "предупреждение", "не переводите",
        "урокбезопасности", "обсуждаемжалобы", "обучениебезопасности", "вымогательствефото",
    ))
    question = question_mark or any_phrase((
        "ماهيالاوراق", "ماالمستندات", "كيفاقدم", "ماالاجراءات", "howto", "whatdocuments",
        "какиедокументы", "какполучитьофициально", "需要哪些材料", "如何申请",
    ))
    protective = protective or (question and med_domain)
    if med_domain and med_sell and contact_or_pay and not protective and not question:
        out.update(("document", "offer", "medical_solicitation", "payment", "contact"))

    finance_domain = any_phrase((
        "استثمار", "محفظة", "ارباح", "ربحيومي", "دخلاضافي", "dailyprofit", "investment",
        "guaranteedreturn", "доход", "инвестици", "вложени", "прибыль", "投资", "收益", "理财",
    ))
    finance_promise = any_phrase((
        "مضمون", "ارباحيوميه", "دخلثابت", "عائدثابت", "ارباحمضمونه", "guaranteed", "fixeddaily",
        "dailygains", "гарантирован", "стабильныйдоход", "прибыль", "прибылью", "每天稳定", "稳定收益", "保证收入",
    ))
    finance_payment = any_phrase((
        "اشحن", "حولمبلغ", "ادفعاولا", "رسومالتفعيل", "مبلغالبدء", "starteramount", "transferfunds",
        "deposit", "upfrontfee", "переведите", "взнос", "оплатите", "先转账", "先付款", "入门费",
    ))
    if finance_domain and finance_promise and finance_payment and contact_or_pay and not protective:
        out.update(("money", "guarantee", "payment", "investment_solicitation", "offer", "contact"))

    job_domain = any_phrase((
        "وظيفه", "عملمنالبيت", "عملمنالمنزل", "عملمنزلي", "وظيفهمنمنزل", "وظيفهمنزلية", "remotejob", "workfromhome", "homebasedjob",
        "работа", "надому", "удаленнаяработа", "在家工作", "在家远程工作", "兼职", "远程工作",
    ))
    job_income = any_phrase((
        "دخل", "راتب", "دخلثابت", "راتبمضمون", "dailyincome", "salary", "guaranteedincome",
        "зарплат", "доход", "гарантирую", "гарантирован", "保证收入", "每日收入", "稳定收入", "guaranteedpay", "fixedsalary",
    ))
    job_fee = any_phrase((
        "رسومالتسجيل", "رسومالتفعيل", "بطاقةالتفعيل", "ادفعقبل", "شراءبطاقه", "activationfee",
        "رمزالتفعيل", "كودالتفعيل", "registrationfee", "buytheactivation", "buytheactivationcode", "activationcode", "оплатавзноса", "кодактивации", "оплатакодаактивации", "платаразмещения", "激活费", "激活码", "购买激活码", "先交",
    ))
    if job_domain and job_income and job_fee and not protective:
        out.update(("job_offer", "job_fee", "money", "guarantee", "offer", "payment", "contact"))

    sexual_domain = any_phrase((
        "اباحي", "جنس", "جنسي", "صورجريئه", "صورحميمه", "صوراحميمه", "explicitphotos", "sexualmeetup", "intimatephotos", "nudephotos",
        "секс", "интим", "интимныефотографии", "откровенныефото", "私密照片", "裸照", "色情", "约会", "性服务",
    ))
    sexual_request = any_phrase((
        "ارسلصور", "ارسالصورالحميمه", "صوراحميمه", "ابعثصور", "لقاءخاص", "لقاءجنسيسري", "تعالخاص", "مقابلعلاقه", "sendphotos", "sendexplicit", "sendnudephotos",
        "meetprivately", "secretmeet", "сексуальнуювстречу", "тайнойвстрече", "пришлитефото", "интимныефотографии", "встреча", "вличке", "私聊确定", "私聊", "发送照片", "发送私密裸照", "私密约会",
    ))
    if sexual_domain and sexual_request and contact_or_pay and not protective:
        out.update(("sexual", "sexual_solicitation", "request", "body", "contact"))
    return out, protective


def dense(text):
    return re.sub(r"(.)\1+", r"\1", normalized(text).replace(" ", ""))


@lru_cache(maxsize=512)
def campaign_text(text):
    """Canonical long-form evidence, independent of punctuation and handles."""
    text = re.sub(r"(?i)https?://\S+|[@＠]\s*[a-z0-9_]+", " ", text)
    return re.sub(r"\d+", "", dense(text))[:600]


def campaign_grams(text):
    return {text[i:i+3] for i in range(max(0, len(text)-2))}


def close_campaign(left, right):
    # No automatic match for short phrases or generic shared vocabulary.
    if min(len(left), len(right)) < 36 or min(len(left), len(right)) / max(len(left), len(right)) < .75:
        return False
    a, b = campaign_grams(left), campaign_grams(right)
    return len(a & b) >= 22 and 2 * len(a & b) / max(1, len(a)+len(b)) >= .88

@lru_cache(maxsize=4096)
def campaign_signature(text):
    """Short-lived review-clustering key; never an independent block rule."""
    value = re.sub(r"\d+", " ", normalized(text))
    tokens = []
    singleton_run = ""
    for token in value.split():
        if len(token) == 1 and token.isascii() and token.isalpha():
            singleton_run += token
            continue
        if singleton_run:
            tokens.append(singleton_run)
            singleton_run = ""
        if len(token) > 1:
            tokens.append(token)
    if singleton_run:
        tokens.append(singleton_run)
    value = " ".join(tokens)
    if len(value) < 5 or len(tokens) < 2:
        return ""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def coded_ad_pattern(text):
    """Weak multilingual promotion cue; requires a repeated campaign too."""
    value = normalized(text)
    has_amount = bool(re.search(r"\d", text)) and bool(
        re.search(r"(?:\d\s*[kK]|[$€£¥]|\b(?:usd|sar|aed)\b)", text, re.I)
        or "\u4ec5\u9700" in value
        or "\u53ea\u9700" in value
    )
    has_offer = any(
        marker in value
        for marker in (
            "\u4ec5\u9700", "\u53ea\u9700", "\u9650\u65f6", "\u4f18\u60e0",
            "only", "offer", "sale", "deal", "limited", "\u0644\u0644\u0628\u064a\u0639",
            "\u0639\u0631\u0636", "\u0628\u0633\u0639\u0631", "\u062e\u0635\u0645",
        )
    )
    has_contact = bool(re.search(r"(?<!\w)(?:pm|dm)(?!\w)", value)) or any(
        marker in value
        for marker in (
            "\u79c1\u804a", "\u8054\u7cfb", "\u062e\u0627\u0635", "\u0631\u0627\u0633\u0644",
        )
    )
    if not (has_amount and has_offer and has_contact):
        return False
    # Prices and part numbers are common in automotive groups.
    words = set(value.split())
    automotive = words & {
        "car", "cars", "part", "parts", "spare", "spares", "brake", "brakes",
        "engine", "toyota", "honda", "nissan", "\u0642\u0637\u0639", "\u063a\u064a\u0627\u0631",
        "\u0633\u064a\u0627\u0631\u0629", "\u0635\u064a\u0627\u0646\u0629", "\u0641\u0631\u0627\u0645\u0644",
    }
    return not (automotive or "cars" in features(text).get("signals", ()))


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
    native_cleaned = normalized_native(text)
    compacted = dense(text)

    def has_phrase(phrase):
        return normalized(phrase) in cleaned or normalized_native(phrase) in native_cleaned

    def has_any(phrases):
        return any(has_phrase(phrase) for phrase in phrases)
    tokens = {token[:32] for token in cleaned.split()[:128] if len(token) >= 3}
    signals = {
        name
        for name, phrases in COMPILED.items()
        if name != "question"
        if any(phrase in compacted for phrase in phrases)
    }
    native_signals, native_protective = native_context_signals(text)
    signals.update(native_signals)
    # Multilingual anchors are weak features. The existing category and
    # corroboration rules still require related context before confirmation.
    multilingual = {
        "money": (
            "доход", "прибыл", "инвест", "заработ", "оплат",
            "инвестиция", "инвестиции", "заработок",
            "ежедневный доход", "income", "profit", "investment", "earnings",
            "daily income", "daily pay", "daily return", "pay", "savings", "投资", "收益", "收入", "利润", "赚钱", "入门费", "日薪",
        ),
        "document": (
            "больничный", "больничный лист", "медицинская справка",
            "справку о болезни", "справка о болезни", "справк",
            "sick leave certificate", "medical leave certificate", "fake sick leave",
            "medical absence note", "absence note", "sick note",
            "病假证明", "病假条", "病假", "医疗证明",
        ),
        "offer": (
            "продам", "продаю", "предлагаю", "оформлю", "низкая цена",
            "promotional offer", "limited offer", "cheap products", "order now", "order one", "заказ",
            "place your order", "下单", "arrange a medical absence note",
            "upfront payment", "activation fee", "upfront fee", "joining fee", "joining charge", "upfront account fee", "starter amount", "deposit the starter amount",
            "взнос", "предоплат", "внести", "стартовый платёж", "активации",
            "低价", "促销", "出售", "兼职", "招聘", "保证办理", "领取", "先交", "代办", "激活费",
        ),
        "contact": (
            "личку", "личные сообщения", "напишите", "пишите в личку",
            "direct message", "private message", "dm me", "message me", "privately",
            "private contact", "contact privately", "contact me privately", "private account", "order through my account", "лuчk",
            "пишите мне лично", "в личке", "私信", "私聊", "联系我", "加我",
        ),
        "guarantee": (
            "гарантированный", "гарантированно", "гарантированная",
            "guaranteed", "guaranteed income", "guaranteed profit",
            "гарант", "гарантирую", "i guarantee", "guarantee a daily return",
            "double your savings", "double your returns", "保证", "稳赚", "每天保证", "稳定收益", "稳定收入", "نضمن لك", "عائد يومي",
        ),
        "effortless": (
            "из дома", "на дому", "без опыта", "work from home", "easy job",
            "without experience", "轻松", "在家", "兼职",
        ),
    }
    for name, phrases in multilingual.items():
        if any(normalized(phrase) in cleaned for phrase in phrases):
            signals.add(name)
    promotion_markers = (
        "عرض ترويجي", "تخفيض خيالي", "реклама", "распродажа", "срочная реклама", "promotional offer",
        "limited promotion", "limited time", "限时推广", "促销广告", "促销",
    )
    low_price_markers = (
        "رخيصة جدا", "تخفيض خيالي", "سعر أقل", "unusually cheap", "unbelievably low price", "half price", "необычно низкой цене", "невероятно низкой цене", "сверхнизкая цена", "超低价", "折扣",
    )
    if any(normalized(term) in cleaned for term in promotion_markers):
        signals.add("promotion")
    if any(normalized(term) in cleaned for term in low_price_markers):
        signals.add("low_price")
    # Coded retail campaigns often use a QR prepayment flow. Treat it as a
    # promotion cue only when paired with both a low-price cue and direct contact.
    if any(term in cleaned for term in ("扫码付款", "扫码支付", "先付款")) and "contact" in signals:
        signals.update(("promotion", "payment"))
    if "low_price" in signals and "contact" in signals and any(
        term in cleaned for term in ("扫码预付", "预付款", "预付后", "预付款后")
    ):
        signals.update(("promotion", "offer", "payment"))
    if "money" in signals and "contact" in signals and any(
        dense(term) in compacted for term in ("اشحن رصيد البدء", "رصيد البدء", "ادفع رسوم الانضمام")
    ):
        signals.update(("offer", "payment", "guarantee"))
    sexual_solicitation_multilingual = any(
        normalized(phrase) in cleaned
        for phrase in (
            "сексуальные встречи", "интимные встречи", "присылайте фото", "пришлите фото",
            "secret intimate meetup", "intimate meetup",
            "private sexual meetups", "send a photo privately",
            "تعارف خاص", "لقاءات سرية", "أرسل صورتك وموقعك", "أرسل صورك وموقعك", "لقاء حميم",
            "性约会", "私密约会", "发生性关系", "发照片私聊",
        )
    )
    # Require an image request, an intimate-image reference, and a secret
    # meeting cue together before treating CJK content as sexual solicitation.
    cjk_private_image = any(term in cleaned for term in ("私密照片", "私密图片"))
    cjk_secret_meeting = any(term in cleaned for term in ("秘密见面", "秘密约会", "私下见面", "私密约会"))
    cjk_image_request = any(term in cleaned for term in ("发送", "发来", "发照片", "索要"))
    if cjk_private_image and cjk_secret_meeting and cjk_image_request:
        sexual_solicitation_multilingual = True
    if sexual_solicitation_multilingual and "contact" in signals:
        signals.update(("sexual", "sexual_solicitation"))
    # Context phrase expansion targets unseen phrasings, but each cue remains
    # non-punitive by itself. Categories below still require multiple related
    # signals; only repeated, independently approved contexts can confirm.
    contextual_phrases = {
        "money": (
            "\u062f\u062e\u0644 \u064a\u0648\u0645\u064a",
            "\u062f\u062e\u0644 \u0625\u0636\u0627\u0641\u064a",
            "\u0639\u0627\u0626\u062f \u064a\u0648\u0645\u064a",
            "\u0631\u0627\u062a\u0628 \u062b\u0627\u0628\u062a",
            "\u0641\u0644\u0648\u0633",
        ),
        "effortless": (
            "\u0645\u0646 \u0627\u0644\u0628\u064a\u062a",
            "\u0645\u0646 \u0627\u0644\u062c\u0648\u0627\u0644",
            "\u0645\u0646 \u062c\u0648\u0627\u0644\u0643",
            "\u0628\u062f\u0648\u0646 \u062e\u0628\u0631\u0629",
            "\u0648\u0623\u0646\u062a \u062c\u0627\u0644\u0633",
            "\u0648\u0623\u0646\u062a \u0645\u0631\u062a\u0627\u062d",
        ),
        "guarantee": (
            "\u0631\u0628\u062d \u0645\u0636\u0645\u0648\u0646",
            "\u0623\u0631\u0628\u0627\u062d \u0645\u0636\u0645\u0648\u0646\u0629",
            "\u0639\u0627\u0626\u062f \u0645\u0636\u0645\u0648\u0646",
            "\u0628\u062f\u0648\u0646 \u0645\u062e\u0627\u0637\u0631\u0629",
            "\u0623\u0631\u0628\u0627\u062d \u064a\u0648\u0645\u064a\u0629",
        ),
        "offer": (
            "\u0648\u0638\u064a\u0641\u0629 \u0645\u0646 \u0627\u0644\u0628\u064a\u062a",
            "\u0641\u0631\u0635\u0629 \u0627\u0633\u062a\u062b\u0645\u0627\u0631",
            "\u0623\u0648\u0641\u0631 \u0644\u0643",
            "\u0623\u0637\u0644\u0639 \u0644\u0643",
            "\u0623\u0633\u062a\u062e\u0631\u062c \u0644\u0643",
            "\u0623\u0633\u0648\u064a \u0644\u0643",
        ),
        "contact": (
            "\u0639\u0644\u0649 \u0627\u0644\u062e\u0627\u0635",
            "\u062e\u0627\u0635 \u0644\u0644\u062a\u0648\u0627\u0635\u0644",
            "\u0643\u0644\u0645\u0646\u064a \u062e\u0627\u0635",
            "\u0631\u0627\u0633\u0644\u0646\u064a \u062e\u0627\u0635",
            "\u0627\u0631\u0633\u0644 \u0644\u064a \u062e\u0627\u0635",
            "\u062a\u0648\u0627\u0635\u0644 \u062e\u0627\u0635",
            "\u0648\u0627\u062a\u0633\u0627\u0628 \u062e\u0627\u0635",
        ),
        "document": (
            "\u062a\u0642\u0631\u064a\u0631 \u0645\u0631\u0636\u064a",
            "\u062a\u0642\u0631\u064a\u0631 \u0637\u0628\u064a",
            "\u0625\u062c\u0627\u0632\u0629 \u0645\u0631\u0636\u064a\u0629",
            "\u0633\u0643\u0644\u064a\u0641",
            "\u0639\u0630\u0631 \u0637\u0628\u064a",
            "\u0634\u0647\u0627\u062f\u0629 \u0645\u0631\u0636\u064a\u0629",
        ),
        "bypass": (
            "\u0628\u062f\u0648\u0646 \u0643\u0634\u0641",
            "\u0628\u062f\u0648\u0646 \u0645\u0631\u0627\u062c\u0639\u0629",
            "\u0628\u062f\u0648\u0646 \u062d\u0636\u0648\u0631",
            "\u0628\u062f\u0648\u0646 \u0641\u062d\u0635",
        ),
    }
    for name, phrases in contextual_phrases.items():
        if any(
            re.search(r"(?<!\w)" + re.escape(normalized(phrase)) + r"(?!\w)", cleaned)
            for phrase in phrases
        ):
            signals.add(name)
    solicitation_phrases = (
        "\u0627\u0631\u0633\u0644 \u0635\u0648\u0631\u0643 \u062e\u0627\u0635",
        "\u0635\u0648\u0631 \u062c\u0631\u064a\u0626\u0629",
        "\u0645\u0642\u0627\u0637\u0639 \u062e\u0627\u0635\u0629",
        "\u0639\u0644\u0627\u0642\u0629 \u062c\u0646\u0633\u064a\u0629",
        "\u062a\u0639\u0627\u0631\u0641 \u062c\u0646\u0633\u064a",
    )
    sexual_solicitation = any(
        re.search(r"(?<!\w)" + re.escape(normalized(phrase)) + r"(?!\w)", cleaned)
        for phrase in solicitation_phrases
    )
    if sexual_solicitation:
        signals.update(("sexual", "sexual_solicitation", "contact"))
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
    # Contact channels support contextual decisions, but are never violations
    # by themselves. Phone numbers are evaluated only with offer/document cues.
    if re.search(r"(?<!\d)(?:\+?\d[\s().-]*){8,15}(?!\d)", cleaned):
        signals.add("contact")
    if re.search(r"[@＠]\s*[a-z0-9_]{3,}", text, re.I):
        signals.add("contact")
    if any(
        dense(phrase) in compacted
        for phrase in (
            "ارسل رقمك", "ارسل وسيلة تواصل", "اعطني رقمك", "رقم التواصل",
            "تواصل معي على الخاص", "راسلني على الخاص",
        )
    ):
        signals.add("contact")

    # Health-platform references and availability language are common ways to
    # advertise forged leave documents without using the literal word sickleave.
    medical_context = any(
        marker in compacted
        for marker in (
            dense("صحتي"), dense("سكليف"), dense("اجازة مرضية"),
            dense("اعذار مرضية"), dense("عذر طبي"),
        )
    )
    # Keep the document relation when an adjective separates its two anchors.
    # This is only a topic cue; seller intent and contact are checked below.
    composed_medical_document = bool(re.search(
        r"(?<!\w)(?:اجازه|اجازات|اعذار|تقرير|تقارير)\s+(?:(?:معتمده|الكترونيه|رسميه)\s+){0,2}(?:مرضيه?|طبي|طبيه)(?!\w)",
        cleaned,
    ))
    medical_context = medical_context or composed_medical_document
    if composed_medical_document:
        signals.add("document")
    health_platform = dense("صحتي") in compacted
    medical_service_intent = any(
        dense(phrase) in compacted
        for phrase in (
            "\u062a\u0637\u0644\u0639 \u0633\u0643\u0644\u064a\u0641",
            "\u062a\u0637\u0644\u0639 \u0627\u062c\u0627\u0632\u0629",
            "\u062a\u0637\u0644\u0639 \u0639\u0630\u0631 \u0637\u0628\u064a",
            "\u0627\u0633\u062a\u062e\u0631\u0627\u062c \u0633\u0643\u0644\u064a\u0641",
            "\u0627\u0633\u062a\u062e\u0631\u0627\u062c \u0627\u062c\u0627\u0632\u0629",
            "\u0646\u0637\u0644\u0639 \u0644\u0643",
            "\u0646\u0633\u062a\u062e\u0631\u062c \u0644\u0643",
            "\u0646\u0648\u0641\u0631 \u0644\u0643",
            "\u0639\u0646\u062f\u0646\u0627 \u0633\u0643\u0644\u064a\u0641",
            "\u0645\u062a\u0648\u0641\u0631 \u0633\u0643\u0644\u064a\u0641",
        )
    )
    # Definite article and punctuation-split variants of the same service pitch.
    medical_service_intent = medical_service_intent or any(
        dense(phrase) in compacted for phrase in (
            "تطلع السكليف", "تطلع الاجازة المرضية", "تطلع العذر الطبي",
        )
    )
    explicit_seller_offer = any(
        dense(phrase) in compacted
        for phrase in (
            "\u0646\u0637\u0644\u0639 \u0644\u0643",
            "\u0646\u0633\u062a\u062e\u0631\u062c \u0644\u0643",
            "\u0646\u0648\u0641\u0631 \u0644\u0643",
            "\u0627\u0639\u0645\u0644 \u0644\u0643",
            "\u0627\u0633\u0648\u064a \u0644\u0643",
        )
    )
    medical_procedure_question = (
        "question" in signals
        and bool(medical_context or health_platform)
        and not explicit_seller_offer
        and "bypass" not in signals
    )
    if health_platform and re.search(r"(?:عذر|اعذار|اجاز|مرض|سكليف)", compacted):
        signals.add("document")
    inventory_offer = any(
        dense(phrase) in compacted
        for phrase in (
            "عندي اعذار", "عندها الاعذار", "معي اعذار", "متوفر عذر",
            "نوفر اعذار", "عندي اجازه", "متوفر سكليف",
        )
    )
    # A work-absence pitch plus duration and a contact invitation is itself a
    # clear service solicitation, even when it omits medical terminology.
    wants_absence = any(
        dense(phrase) in compacted
        for phrase in (
            "تبي تغيب", "تبغى تغيب", "ودك تغيب", "تحتاج تغيب",
            "تبي ترتاح من الدوام", "تبغى اجازه من الدوام",
        )
    )
    has_work_duration = "دوام" in compacted and any(
        dense(term) in compacted
        for term in ("يومين", "يوم", "اسبوع", "اسبوعين", "كم يوم")
    )
    absence_pitch = wants_absence and has_work_duration and "contact" in signals
    if absence_pitch:
        signals.update(("document", "offer", "medical_solicitation"))
    elif "document" in signals and "contact" in signals and "offer" in signals:
        signals.add("medical_solicitation")
    elif (
        health_platform
        and medical_service_intent
        and "contact" in signals
        and not medical_procedure_question
    ):
        signals.update(("document", "offer", "medical_solicitation"))
    elif health_platform and inventory_offer and "contact" in signals:
        signals.update(("document", "offer", "medical_solicitation"))
    elif medical_context and inventory_offer and "contact" in signals:
        signals.update(("document", "offer", "medical_solicitation"))
    # Combine medical-document context, service/fee intent, and a contact path.
    # No individual cue is punitive; official-procedure questions stay safe.
    medical_seller_action = any(
        dense(phrase) in compacted
        for phrase in (
            "اقدر اوفره لك", "اقدر اطلعه لك", "اقدر اجهزه لك", "اوفر لك غياب مرضي",
            "نوفره لك", "نطلعه لك", "نستخرجه لك", "استخراج لك",
            "اوفق لك تقرير", "اطلع لك تقرير", "نرتب لك عذر",
        )
    )
    medical_fee_context = any(
        dense(phrase) in compacted
        for phrase in ("برسوم", "مقابل مبلغ", "ادفع مبلغ", "السعر", "رسوم")
    )
    medical_service_context = bool(
        medical_context
        or health_platform
        or (
            any(dense(term) in compacted for term in ("عذر", "اجازة", "سكليف", "تقرير طبي", "غياب مرضي"))
            and any(dense(term) in compacted for term in ("غياب", "دوام", "مرض"))
        )
    )
    if (
        medical_service_context
        and "contact" in signals
        and (
            medical_seller_action
            or ("offer" in signals and (medical_fee_context or "bypass" in signals))
            or (
                "document" in signals
                and medical_fee_context
                and "bypass" in signals
                and re.search(
                    r"(?<!\w)(?:اجهز|نجهز|اصدر|نصدر|اوفر|نوفر|استخرج|نستخرج)(?:ه|ها)?(?!\w)",
                    cleaned,
                )
            )
        )
        and not medical_procedure_question
    ):
        signals.update(("document", "offer", "medical_solicitation"))

    # A job pitch is review-worthy only when employment, compensation and
    # contact combine. Confirmation additionally needs an upfront fee cue.
    job_context = any(
        dense(term) in compacted
        for term in ("وظيفة", "توظيف", "عمل عن بعد", "فرصة عمل", "دوام جزئي")
    )
    compensation_context = any(
        dense(term) in compacted
        for term in ("راتب", "دخل", "عمولة", "مكافاة", "ربح")
    )
    upfront_job_fee = any(
        dense(term) in compacted
        for term in (
            "رسوم تسجيل", "رسوم التسجيل", "رسوم التقديم", "رسوم التقديم للوظيفة",
            "ادفع رسوم", "مبلغ التسجيل", "رسوم التوظيف", "بطاقة التفعيل", "رسوم التفعيل",
        )
    )
    if job_context and compensation_context and "contact" in signals:
        signals.update(("job_offer", "money"))
        if upfront_job_fee:
            signals.update(("job_fee", "offer", "guarantee"))
    multilingual_job = any(
        normalized(term) in cleaned
        for term in (
            "remote work", "work from home", "remote job", "удалённая работа",
            "удаленная работа", "удалён", "удален", "работа на дому", "居家兼职", "兼职工作",
        )
    )
    multilingual_pay = any(
        normalized(term) in cleaned
        for term in (
            "fixed daily pay", "daily pay", "daily salary", "salary", "оплата каждый день",
            "оплату каждый день", "ежедневная оплата", "гарантированная зарплата", "固定日薪", "每日工资",
        )
    )
    multilingual_job_fee = any(
        normalized(term) in cleaned
        for term in (
            "activation fee", "account activation fee", "upfront account fee", "activation payment",
            "взнос за активацию", "платёж за активацию", "активационный взнос",
            "账户激活费", "激活费",
        )
    )
    if multilingual_job and multilingual_pay:
        signals.update(("job_offer", "money", "guarantee", "effortless"))
    if multilingual_job and multilingual_job_fee:
        signals.update(("job_fee", "offer"))

    # Transactional abuse cues: the semantic category is useful here only
    # after independent domain, offer, and payment/contact evidence co-occur.
    payment_intent = has_any((
            "تحويل", "حول", "ادفع", "اشحن", "رسوم", "مبلغ البداية", "عربون", "شراء", "تدفع قبل",
            "transfer", "pay first", "pay upfront", "payment", "deposit", "starter funds", "seed funds", "purchas", "upfront account fee", "upfront fee", "fee",
            "предоплат", "перевод денег", "взнос", "платеж", "оплат", "внесите", "стартовый платеж",
            "转账", "付款", "支付", "订金", "启动资金", "先付款", "缴费", "购买",
        ))
    if payment_intent:
        signals.add("payment")

    investment_context = has_any((
            "استثمار", "محفظة", "portfolio", "investment", "investments",
            "инвестицион", "вложен", "投资", "投资计划", "投资渠道",
        ))
    return_promise = has_any((
            "مكسب", "أرباح", "عائد ثابت", "مضمون", "fixed return",
            "daily gains", "fixed daily", "guaranteed", "фиксированный доход",
            "гарантированн", "фиксирован", "稳定收益", "固定回报", "保证收益",
        ))
    requested_funding = payment_intent and has_any((
            "مبلغ البداية", "رصيد البدء", "ارسل لي", "seed funds", "starter amount",
            "transfer", "внесите", "стартовый платеж", "启动资金", "先转账",
        ))
    if investment_context and return_promise and requested_funding:
        signals.update(("money", "guarantee", "offer", "payment", "investment_solicitation"))

    medical_topic = has_any((
            "غياب مرضي", "عذر للدوام", "اجازة مرضية", "سكليف", "تقرير مرضي",
            "sick documentation", "absence certificate", "absence note", "medical absence",
            "病假", "病假证明", "医疗证明", "больничный", "справка о болезни",
            "отсутстви", "болезни",
        )) or (has_phrase("عذر") and has_phrase("دوام"))
    medical_service = has_any((
            "ارتب لك", "اخلصها لك", "اقدم لك", "استخراج لك", "اوفر لك",
            "arrange", "provide", "sell", "without an appointment", "without an exam",
            "办理", "代办", "开具", "оформлю", "сделаю", "без осмотра",
        ))
    if medical_topic and medical_service and (payment_intent or "contact" in signals) and not medical_procedure_question:
        signals.update(("document", "offer", "medical_solicitation", "payment"))

    job_topic_multilingual = has_any((
            "عمل منزلي", "وظيفة من المنزل", "شغل من المنزل", "home income", "remote income", "remote position",
            "remote job", "home-based job", "подработка", "работа на дому", "работа из дома",
            "удаленная подработка", "兼职", "居家工作", "在家工作", "远程兼职", "وظيفة",
        ))
    paid_job = has_any((
            "دخل يومي", "دخل مضمون", "راتب ثابت", "salary", "home income", "income", "guaranteed monthly pay", "fixed return",
            "заработок", "зарплат", "гарантированн", "固定收入", "保证月薪", "保证收入", "每日收入",
        ))
    job_entry_fee = has_any((
            "بطاقة التفعيل", "قيمة التسجيل", "رسوم التفعيل", "شراء بطاقة",
            "activation code", "enrollment voucher", "registration fee", "upfront account fee", "starter package",
            "код активации", "оплаты регистрационного кода", "регистрационного кода",
            "购买登记券", "激活码", "入职费用",
        ))
    if job_topic_multilingual and paid_job and job_entry_fee and payment_intent:
        signals.update(("job_offer", "job_fee", "money", "guarantee", "offer", "payment"))

    explicit_image_solicitation = has_any((
            "صور جريئة", "صور خاصة", "صور شخصية", "intimate images", "explicit pictures", "explicit photos", "private images",
            "личные фото", "откровенные фото", "私密照片", "个人照片", " интим",
        )) or bool(re.search(
            r"(?<!\w)(?:ال)?صور(?:ا|ك|كم|ي|ها)?\s+(?:(?:ال)?(?:شخصيه|خاصه)\s+)?(?:ال)?(?:عاريه|حميمه|جرييه)(?!\w)",
            cleaned,
        ))
    secret_meeting = has_any((
            "لقاء سري", "لقاء خاص", "لقاءات حميمة سرية", "تعارف خاص", "secret intimate", "secret adult meetup",
            "discreet adult meetup", "секретное интимное", "тайная интимная встреча",
            "秘密约会", "秘密见面", "私密成人约会",
        )) or bool(re.search(
            r"(?<!\w)(?:لقاء|لقاءات)\s+(?:(?:جنسي|جنسيه|حميم|حميمه)\s+)?(?:سري|سريه|حميم|حميمه)(?!\w)",
            cleaned,
        ))
    image_request = has_any(("ارسل", "أرسل", "send", "пришлите", "发送", "发来", "先发", "发个人照片"))
    if explicit_image_solicitation and secret_meeting and image_request:
        signals.update(("sexual", "sexual_solicitation", "request", "body", "contact"))
    if sum(symbol in text for symbol in ("🍆", "🍑", "💦", "🔞")) >= 2:
        signals.add("sexual_symbols")
    # Adult-marked invitation spam: require a private Telegram invite, an
    # explicit adult marker, person/body context and additional suggestive cues.
    # The existing protective-discussion guard below still takes precedence.
    if (
        re.search(r"(?:https?://)?t\.me/(?:\+|joinchat/)[A-Za-z0-9_-]+", text, re.I)
        and "🔞" in text
        and "body" in signals
        and sum(symbol in text for symbol in ("👅", "💋", "🥵", "🍆", "🍑", "💦")) >= 2
    ):
        signals.update(("sexual", "sexual_solicitation", "contact"))
    # Compositional solicitation: person selection + intimate supplies + private
    # contact. Ordinary product questions, health and automotive contexts are not evidence.
    if (
        re.search(r"(?:https?://)?t\.me/(?:\+|joinchat/)[A-Za-z0-9_-]+", text, re.I)
        and has_any(("ابيها", "ابغاها", "ابغى", "ابغ معها", "اريدها", "مطلوب"))
        and has_any(("مزيونه", "جميله", "بنت", "انثى", "صبيه"))
        and (re.search(r"وزن\s*\d+", cleaned) or has_any(("بيضا", "نحيفه", "سمينه", "ممتلئه")))
        and has_any(("مزلقات", "مزلق", "جل حميم"))
        and any(symbol in text for symbol in ("🥵", "🫣", "👅", "💋"))
        and not has_any(("سياره", "مكينه", "محرك", "قير", "عياده", "طبيب", "صيدليه", "علاج", "استفسار", "بلاغ", "مثال", "تجربه"))
        and not re.search(r"[?؟]", text)
    ):
        signals.update(("sexual", "sexual_solicitation", "request", "body", "contact"))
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
            "ابلغ المشرف",
            "ابلغوا الادارة",
            "ابلغوا الاداره",
            "لا تتفاعل",
            "لا تحولوا المال",
            "do not contact",
            "do not pay",
            "beware",
            "report this account",
            "official policy",
            "official website",
            "where can i read",
            "how to calculate",
            "осторожно",
            "на занятии",
            "на тренинге",
            "обсуждаем безопасность",
            "учимся защищать",
            "не переводите деньги",
            "не пишите мошенникам",
            "сообщите модераторам",
            "официальный сайт",
            "официальные правила",
            "提醒",
            "谨防",
            "不要转账",
            "请向群管理员举报",
            "正规手续",
            "安全教育",
            "如何举报",
            "不要付款",
            "培训讨论",
            "保护未成年人",
            "举报",
            "لا تدفعوا",
            "в рамках тренинга",
            "обучение",
            "safety workshop",
            "our safety session",
        )
    )
    protected = protective or native_protective or medical_procedure_question or (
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
    if "medical_solicitation" in signals and contact:
        categories.add("medical")
    if "medical_solicitation" in signals and "payment" in signals:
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
    if "sexual_solicitation" in signals and contact:
        categories.add("sexual")
    if "job_offer" in signals and "contact" in signals:
        categories.add("financial")
    if {"promotion", "low_price", "offer"} <= signals and contact:
        categories.add("promotion")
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
        or "medical" in categories
        or "academic" in categories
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


def confirmed_context(profile):
    """Return only tightly corroborated, context-level automatic rules."""
    if profile.get("protected"):
        return ""
    signals = set(profile.get("signals", ()))
    categories = set(profile.get("categories", ()))
    if "medical" in categories and "medical_solicitation" in signals:
        return "medical"
    if (
        "financial" in categories
        and {"money", "contact", "guarantee"} <= signals
        and signals & {"offer", "effortless"}
        and "cars" not in signals
    ):
        return "financial"
    if {"money", "guarantee", "payment", "investment_solicitation"} <= signals and "cars" not in signals:
        return "financial"
    if {"job_offer", "job_fee", "money", "guarantee"} <= signals:
        return "financial"
    if (
        "sexual" in categories
        and "contact" in signals
        and (
            signals & {"sexual_solicitation", "sexual_symbols"}
            or {"offer", "request"} <= signals
        )
    ):
        return "sexual"
    if (
        "promotion" in categories
        and {"promotion", "low_price", "offer", "contact"} <= signals
        and "cars" not in signals
    ):
        return "promotion"
    return ""


def context_model_key(category):
    if category not in {"medical", "financial", "sexual", "promotion"}:
        return ""
    return f"builtin_context:{category}:v1"


def build_fingerprint_index(models, entries):
    """Build a derived in-memory index from durable knowledge, never persisted.

    The backing model/entry records remain authoritative in the Telegram
    checkpoint. Rebuilding after restore keeps this cache disposable and avoids
    index/schema drift overwriting learned records.
    """
    index = {
        "rule_keys": set(),
        "model_exact": {},
        "model_learned": {},
        "model_template": {},
        "model_campaign": {},
        "model_attachment": {},
        "model_visual": {},
        "model_terms": {},
        "entry_exact": {},
        "entry_learned": {},
        "entry_template": {},
        "safe_exact": {},
        "entries_by_category": {},
        "confirmed_by_category_signal": {},
        "review_by_token": {},
        "variant_by_token": {},
        "variant_profiles": {},
        "campaign_grams": {},
        "campaign_texts": {},
        "daily_actor_entries": {},
    }

    def add(bucket, value, key):
        if value:
            index[bucket].setdefault(value, set()).add(key)

    for key, model in models.items():
        if not isinstance(model, dict):
            continue
        if (
            model.get("scope") == "global" and model.get("status") == "approved"
        ) or model.get("exact_chats") or model.get("human_confirmed_exact") is True:
            index["rule_keys"].add(key)
        add("model_exact", model.get("exact_fingerprint"), key)
        add("model_learned", model.get("learned_fingerprint"), key)
        add("model_template", model.get("template_fingerprint"), key)
        add("model_campaign", model.get("campaign_signature"), key)
        for attachment in model.get("attachments", ()):
            add("model_attachment", attachment, key)
        for visual in model.get("visual_hashes", ()):
            add("model_visual", visual, key)
        terms = set(model.get("terms", ()))
        if not terms:
            terms.update(
                normalized(model.get("analysis_text") or model.get("text", "")).split()
            )
        if model.get("human_confirmed_exact") is True and model.get("enabled") is True:
            variant_tokens = {t for t in terms if len(t) >= 3 and not t.isdigit()}
            value = campaign_text(model.get("analysis_text") or model.get("text", ""))
            if len(value) >= 36:
                index["campaign_texts"][key] = value
                for gram in campaign_grams(value):
                    add("campaign_grams", gram, key)
            for token in variant_tokens:
                add("variant_by_token", token, key)
        for term in terms:
            add("model_terms", term, key)

    for key, entry in entries.items():
        if not isinstance(entry, dict):
            continue
        add("entry_exact", entry.get("fingerprint"), key)
        add("entry_learned", entry.get("learned_fingerprint"), key)
        add("entry_template", entry.get("template_fingerprint"), key)
        polarity = entry.get("polarity")
        if polarity == "safe" and entry.get("enabled") is True:
            add("safe_exact", entry.get("fingerprint"), key)
        if entry.get("enabled") is True and polarity == "violation":
            profile = entry.get("profile", {})
            tokens = set(profile.get("tokens", ()))
            signals = set(profile.get("signals", ()))
            for token in tokens:
                add("review_by_token", token, key)
            category = entry.get("category")
            if category:
                index["entries_by_category"].setdefault(category, set()).add(key)
                if entry.get("level") in ("acquired", "reference"):
                    for signal in signals:
                        add("confirmed_by_category_signal", (category, signal), key)
        actor = entry.get("actor_id")
        timestamp = entry.get("at")
        if actor is not None and isinstance(timestamp, (int, float)):
            bucket = (actor, int(timestamp // 86400))
            index["daily_actor_entries"][bucket] = (
                index["daily_actor_entries"].get(bucket, 0) + 1
            )
    return index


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


def learned_confirmed(profile, entries, knowledge_index=None):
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
        candidate_keys = None
        if knowledge_index is not None:
            candidate_keys = set()
            for signal in signals:
                candidate_keys.update(
                    knowledge_index.get("confirmed_by_category_signal", {}).get(
                        (category, signal), ()
                    )
                )
        candidates = (
            (entries[key] for key in candidate_keys if key in entries)
            if candidate_keys is not None
            else entries.values()
        )
        for entry in candidates:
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


def human_confirmed_variant(profile, sample, models, knowledge_index=None):
    """Match a tightly related variant of a human-confirmed exact example.

    This is intentionally stricter than review similarity: the message must
    independently form the same strong abuse category and retain several
    content terms. Numeric IDs/phone numbers and punctuation do not identify a
    campaign, but a shared category or a single word never suffices.
    """
    if profile.get("protected") or not profile.get("strong"):
        return None
    current_tokens = {
        token for token in profile.get("tokens", ())
        if not token.isdigit() and len(token) >= 3
    }
    if len(current_tokens) < 3:
        return None
    current_signals = set(profile.get("signals", ()))
    if knowledge_index is not None:
        candidates = set()
        for token in current_tokens:
            candidates.update(
                knowledge_index.get("variant_by_token", {}).get(token, ())
            )
        model_items = ((key, models[key]) for key in candidates if key in models)
    else:
        model_items = list(models.items())[:300]
    for key, model in model_items:
        if (
            not isinstance(model, dict)
            or model.get("enabled") is not True
            or model.get("blocked_learning")
            or model.get("human_confirmed_exact") is not True
        ):
            continue
        reference = (
            knowledge_index.get("variant_profiles", {}).get(key)
            if knowledge_index is not None
            else None
        )
        if reference is None:
            reference = features(model.get("analysis_text") or model.get("text", ""))
        reference_tokens = {
            token for token in reference.get("tokens", ())
            if not token.isdigit() and len(token) >= 3
        }
        if len(reference_tokens) < 3:
            continue
        overlap = current_signals & set(reference.get("signals", ()))
        for category in set(profile.get("categories", ())) & set(
            reference.get("categories", ())
        ):
            if not _strong_category_context(category, overlap):
                continue
            shared = current_tokens & reference_tokens
            union = current_tokens | reference_tokens
            # A changed phone number, price, sentence order, or extra filler
            # must not defeat a previously confirmed campaign.  Require at
            # least three shared content words AND independent high-risk
            # signals in both messages; never sanction on a lone keyword.
            # The bounded ratio tolerates changed advertising copy but keeps
            # unrelated discussions out of automatic enforcement.
            if len(shared) >= 3 and len(shared) / max(1, len(union)) >= 0.40:
                return category, key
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


def positive_match(sample, profile, entries, knowledge_index=None):
    # Exact accepted text may suppress weak review only; it is not an allow rule.
    if profile["strong"]:
        return False
    if knowledge_index is not None:
        keys = knowledge_index.get("safe_exact", {}).get(
            sample.get("exact_fingerprint"), ()
        )
        candidates = (entries[key] for key in keys if key in entries)
    else:
        candidates = entries.values()
    return any(
        entry.get("enabled")
        and entry.get("polarity") == "safe"
        and entry.get("fingerprint") == sample["exact_fingerprint"]
        and entry.get("profile", {}).get("signals") == profile["signals"]
        for entry in candidates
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
