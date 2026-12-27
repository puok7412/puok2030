"""Pure classification and knowledge codecs extracted from RC7; no runtime I/O."""
import copy
import hashlib
import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache
import adaptive_protection as adaptive
import semantic_analysis
import media_analysis
import protection_context as context_policy

TRANSLATE = str.maketrans("أإآٱىؤئةکیکلАаОоЕеСсРрХх", "اااايويهكيكلAaOoEeCcPpXx")
MAX_MODELS = 1000
AUTO_ARCHIVE_BATCH = 256
_AUTO_CATEGORIES = frozenset((*adaptive.CATEGORIES, "promotion"))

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
        if job_topic and job_pitch and personal_contact and not question_or_report and not context_policy.automotive_service(text):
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
    role_category = context_policy.policy(analysis_text, profile)
    if role_category and not positive and knowledge.get("reference_enabled", {}).get(role_category, True):
        return Verdict("confirmed", f"composed {role_category} solicitation", adaptive.context_model_key(role_category))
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


