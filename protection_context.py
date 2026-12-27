"""Pure contextual policy and campaign relation; no Telegram or storage access.

A role combination is required: topic, explicit offer/recruitment, and a route
to private contact, not a banned word. A campaign match is an additional
constraint for retrospective cleanup, never an independently punitive score.
"""
import re
from functools import lru_cache

import adaptive_protection as adaptive


@lru_cache(maxsize=2048)
def words(text):
    # Preserve paragraph boundaries: legacy normalizer drops control characters.
    return adaptive.normalized(" ".join((text or "")[:8192].split()))


_GREETING = re.compile(r"^(?:(?:السلام عليكم(?: ورحمه الله(?: وبركاته)?)?|صباح الخير|مساء الخير|صباح النور|مساء النور|هلا والله|اهلا وسهلا|يا جماعه|اخواني(?: خواتي)?|اخواني واخواتي)(?: |$))+")
_REPORT = re.compile(r"(?:^| )(?:احذر(?:وا)?|تحذير|انتبه(?:وا)?|بلاغ|وصلتني رساله|وصلني اعلان|جاني اعلان|لا تتعامل|لا تحول|هل هذا|كيف اطلع|استفسار|هل يوجد|هل فيه)(?: |$)")
_QUESTION = re.compile(r"^(?:هل|كيف|وين|وش|ايش|كم|متي|اين|انا ابحث|انا ادور|ادور علي|ابحث عن|محتاج وظيفه|ابغي وظيفه)(?: |$)")
_CAR_SERVICE = re.compile(r"(?:شغل (?:في|علي) (?:سيارته|سيارتي|السياره|الموتر)|شغل (?:ميكانيكا|سمكره|دهان|صيانه)|(?:ورشه|ورش) (?:سيارات|صيانه)|قطع غيار|زيت المحرك)")
_CONTACT = re.compile(r"(?:https?://|(?:t|wa)\.me/|[@＠]\s*[a-zA-Z0-9_]{3,}|(?<!\d)(?:\+?\d[ .()-]*){9,15}(?!\d))", re.I)
_PRIVATE = re.compile(r"(?:^| )(?:يتواصل|تواصل(?:وا)?|راسلني|راسلوني|يراسلني|يراسلنا|كلمني|يكلمني|يكلمني خاص|يكلمنا|يدخل خاص|يخش خاص|ادخل خاص|يجي خاص|علي الخاص|بالخاص|خاص|للتواصل|للطلب|واتساب|اتصل بي)(?: |$)")
_JOB = re.compile(r"(?:^| )(?:شغل|يشتغل|تشتغل|وظيفه|وظائف|وظايف|توظيف|فرصه عمل|فرص عمل|عمل عن بعد|دخل|راتب)(?: |$)")
_OFFER = re.compile(r"(?:^| )(?:من|مين|اللي|الي|لي|لمن|للراغبين) (?:يبي|يبغ[اي]|يبغا|حاب|يريد|يحتاج|مهتم|يرغب|تبي|يتمني)(?: |$)|(?:^| )(?:تبي شغل|تبي وظيفه|تبي دخل|نوفر|مطلوب|متاح|متوفر|جاهزه|جاهز|فرصه عمل|عرض|عندنا|عندي|نقدم|نطلع|نضبط|نصدر|نجهز)(?: |$)")
_INCOME = re.compile(r"(?:^| )(?:دخل يومي|دخل ثابت|دخل مضمون|راتب يومي|راتب ثابت|ارباح يوميه|ربح يومي|دخل اضافي|دخل شهري|مكسب يومي)(?: |$)")
_HOME = re.compile(r"(?:من البيت|من المنزل|في منزله|في بيتك|في بيتها|وانت جالس|وانت قاعد|وهو قاعد|بدون دوام|بدون مجهود|عن بعد)")
_MEDICAL = re.compile(r"(?:اجاز(?:ه|ات) (?:مرضيه|طبيه)|سكليف(?:ات)?|عذر طبي|اعذار طبيه|تقرير طبي|تقارير طبيه|شهاد(?:ه|ات) صحيه)")
_SEXUAL = re.compile(r"(?:صور (?:اباحيه|جنسيه|عاريه)|مقاطع (?:اباحيه|جنسيه)|(?:محتوي|محتوى) اباحي|علاق(?:ه|ات) جنسيه|(?:مساج|تدليك) (?:خاص|جنسي)|خدمات جنسيه)")
_RISK = re.compile(r"(?:والله حقيقي|حقيقي والله|حقيقي|مضمون|حقيقه|مجرب|اقسم|صادق|دخل|راتب|ربح|وظايف|وظائف|وظيفه|توظيف)")


def surface_body(text):
    return _GREETING.sub("", words(text)).strip()


def protected(text, profile=None):
    body = surface_body(text)
    p = profile or adaptive.features(text)
    return (p.get("protected") or bool(set(p.get("signals", ())) & {"warning", "question"})
            or bool(_REPORT.search(body) or _QUESTION.search(body)))


def automotive_service(text):
    return bool(_CAR_SERVICE.search(words(text)))


def policy(text, profile=None):
    body = surface_body(text)
    if not body or protected(text, profile):
        return None
    route = bool(_CONTACT.search(text) or _PRIVATE.search(body))
    offer = bool(_OFFER.search(body))
    if not route:
        return None
    if _MEDICAL.search(body) and offer:
        return "medical"
    if _SEXUAL.search(body) and offer:
        return "sexual"
    # A sexualized personal solicitation must combine independent roles:
    # requested person, body descriptors, intimate product and private route.
    # Emoji, weight or a link alone is never sufficient.
    private_channel = bool(re.search(r"(?:https?://)?(?:t[.]me/|wa[.]me/)", text, re.I) or _PRIVATE.search(body))
    person_request = bool(re.search(r"(?:^| )(?:ابيها|ابغاها|ابغيها|اريدها|مطلوب بنت|مطلوب انثي|ابغي بنت)(?: |$)", body))
    person_descriptor = bool(re.search(r"(?:^| )(?:المزيونه|مزيونه|جميله|بنت|انثي|صبيه)(?: |$)", body))
    body_descriptor = bool(re.search(r"(?:^| )(?:وزن|نحيفه|ونحيفه|سمينه|بيضا|بيضاء|جسمها)(?: |$)", body))
    intimate_product = bool(re.search(r"(?:^| )(?:المزلقات|مزلقات|مزلق|المزلق|جل حميم)(?: |$)", body))
    ordinary_context = bool(re.search(r"(?:^| )(?:طبيب|طبيبه|علاج|صيدليه|استفسار|سياره|محرك|قير|زوجتي|عياده)(?: |$)", body))
    if private_channel and person_request and person_descriptor and body_descriptor and intimate_product and not ordinary_context:
        return "sexual"
    if not automotive_service(text) and _JOB.search(body):
        # Generic work/repair + contact is insufficient. A recruitment pitch
        # needs a credibility/compensation cue or an explicit work category.
        if (offer and (_RISK.search(body) or _HOME.search(body))) or (_INCOME.search(body) and _HOME.search(body)):
            return "financial"
    return None


def campaign_body(text):
    # Contacts are stripped only for comparing the campaign's body, never for
    # source proof or safe corrections. Do not remove arbitrary sentences.
    raw = _CONTACT.sub(" ", text or "")
    body = surface_body(raw)
    body = re.sub(r"(?<=يتواصل) خ(?:$| )|(?<=تواصل) خ(?:$| )", " ", body)
    # Intent-slot canonicalization only for known short recruitment pitches.
    # Preserve the rest of the sentence, including distinct products/services.
    if policy(text) == "financial" and _JOB.search(body):
        body = re.sub(r"^(?:من|مين|اللي|الي) (?:يبي|يبغ[اي]|يبغا|يريد|يحتاج|حاب)(?: |$)", " دعوه ", body)
        body = re.sub(r"(?<!\w)(?:شغل|وظيفه|وظائف|وظايف|فرصه عمل)(?!\w)", " توظيف ", body)
        body = re.sub(r"(?<!\w)(?:والله حقيقي|حقيقي والله|حقيقي)(?!\w)", " مصداقيه ", body)
        body = re.sub(r"(?<!\w)(?:يتواصل|تواصل(?:وا)?|يراسلني|راسلني|كلمني|يكلمني)(?: (?:علي الخاص|بالخاص|خاص))?(?!\w)", " تواصل ", body)
    return adaptive.campaign_text(body)


def related(left, right):
    """Nominate a related campaign; never authorize action on resemblance alone."""
    if not left or not right or protected(left) or protected(right):
        return False
    category = policy(left)
    a, b = campaign_body(left), campaign_body(right)
    if min(len(a), len(b)) < 16:
        return False
    # A short campaign needs corroborating semantic roles on both sides.
    # Longer campaigns may be nominated by strong body resemblance; the
    # execution caller independently classifies the actual candidate.
    if min(len(a), len(b)) < 36:
        return bool(category and category == policy(right) and a == b)
    return a == b or adaptive.close_campaign(a, b)
