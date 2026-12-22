"""Read-only projections and private report controls; never a backup/publish engine."""

import asyncio
import html
import io
import secrets
import time

import poll_options

OK_IDENTITY = "OK | مركز إدارة النشر وحماية المحتوى"


def checked_pdf(raw):
    """Open the exact outgoing bytes and parse every page before transmission."""
    import pymupdf
    if not isinstance(raw, bytes) or not raw.startswith(b"%PDF-"):
        raise ValueError("PDF output is not a PDF document")
    with pymupdf.open(stream=raw, filetype="pdf") as document:
        if not document.page_count or document.needs_pass or document.is_repaired:
            raise ValueError("PDF is empty, encrypted or requires repair")
        for page in document:
            page.get_displaylist()
    return raw


def pdf_bytes(lines):
    """Local shaping with bundled MuPDF fonts, no external resources or OCR."""
    import pymupdf  # Loaded only for an explicitly requested PDF.

    document = pymupdf.open()
    # Mobile portrait, deliberately generous Arabic line spacing. All strings
    # are escaped; no user HTML, external images, URLs or attachment execution.
    for start in range(0, max(1, len(lines)), 12):
        page = document.new_page(width=360, height=640)
        body = "".join(
            f"<p>{html.escape(str(line))}</p>" for line in lines[start : start + 12]
        )
        body = "<p><b>" + html.escape(OK_IDENTITY) + "</b></p>" + body
        spare, scale = page.insert_htmlbox(
            pymupdf.Rect(22, 25, 338, 615),
            '<div dir="rtl">' + body + "</div>",
            css="body{font-family:serif;font-size:15px;color:#183245;}"
            "p{text-align:right;line-height:1.65;margin:0 0 12px;}",
            scale_low=0.8,
        )
        if spare < 0 or scale < 0.8:
            document.close()
            raise ValueError("Report exceeds readable mobile page layout")
    document.set_metadata(
        {"title": OK_IDENTITY + " | تقرير النشر والاستطلاعات", "author": "OK"}
    )
    raw = document.tobytes(garbage=4, deflate=True)
    document.close()
    return checked_pdf(raw)


class BotReports:
    def __init__(self, host):
        self.h = host
        self.previews = {}
        self.pdf_lock = asyncio.Lock()
        self.send_lock = asyncio.Lock()

    def markup(self, rows):
        return self.h["InlineKeyboardMarkup"](
            [
                [
                    self.h["InlineKeyboardButton"](label, callback_data=callback)
                    for label, callback in row
                ]
                for row in rows
            ]
        )

    async def scope(self, bot, uid):
        # Publishing authority keeps its existing role/session semantics.
        # Security records use a separate, explicitly granted scope below.
        central = await self.h["_can_use_admin_panel"](bot, uid)
        allowed = list(await self.h["protection"].console.allowed(bot, uid, "details"))
        return central, sorted(allowed)

    async def publication_scope(self, bot, uid, central=False):
        """Destinations the current user may publish into; never grants report access."""
        settings = self.h["get_settings"](uid)
        if self.h["_publishing_restriction"](uid):
            return []
        temp = self.h.get("temp_grants", {}).get(uid)
        temp_chat = None
        if temp and self.h.get("_user_has_active_grant", lambda _uid: False)(uid):
            temp_chat = int(temp.get("chat_id", 0))
        allowed = []
        for raw_cid, chat in list(self.h["known_chats"].items()):
            cid = int(raw_cid)
            if chat.get("type") not in ("group", "supergroup", "channel"):
                continue
            if self.h["_publishing_restriction"](uid, chat_id=cid):
                continue
            blocked = self.h.get("group_permissions", {}).get(cid, {}).get(
                "blocked_admins", set()
            )
            if uid in blocked:
                continue
            if central or cid == temp_chat:
                allowed.append(cid)
                continue
            try:
                member = await bot.get_chat_member(cid, uid)
            except Exception:
                continue
            if member.status in ("creator", "administrator"):
                allowed.append(cid)
        if settings.get("permissions_mode") == "whitelist" and uid not in settings.get("whitelist", set()):
            return []
        return sorted(set(allowed))

    async def may_publish_to(self, bot, uid, cid, central=False):
        return cid in await self.publication_scope(bot, uid, central)

    async def menu(self, update, context):
        if update.effective_chat.type != "private":
            return
        central, allowed = await self.scope(context.bot, update.effective_user.id)
        public_allowed = await self.publication_scope(
            context.bot, update.effective_user.id, central
        )
        if not public_allowed and not allowed:
            return
        sent = await update.effective_message.reply_text(
            "التقارير والإحصائيات — تقارير الحماية خاصة فقط.",
            reply_markup=self.home(central, bool(public_allowed), bool(allowed)),
        )
        self.h.setdefault("_ACTIVE_ADMIN_UI", {})[update.effective_user.id] = (
            update.effective_chat.id, sent.message_id)

    def home(self, central, has_public=True, has_admin=True):
        rows = []
        if has_public:
            rows.append([("النشر والاستطلاعات", "report:groups:pub:0")])
        if has_admin:
            rows.append([("الحماية والإدارة — خاص", "report:groups:admin:0")])
        if central:
            rows.extend(
                [
                    [("تفاصيل الإحصاءات السابقة", "panel:stats")],
                    [("رجوع", "panel:back")],
                ]
            )
        return self.markup(rows)

    def campaigns(self, cid):
        found = {
            int(camp)
            for camp, pairs in self.h["campaign_messages"].items()
            if any(int(chat) == cid for chat, _ in pairs)
        }
        for key in self.h["campaign_base_msg"]:
            if isinstance(key, tuple) and len(key) == 2 and int(key[1]) == cid:
                found.add(int(key[0]))
        return sorted(found)

    def public_lines(self, cid, campaign):
        if campaign not in self.campaigns(cid):
            raise ValueError("Campaign not associated with destination")
        record = self.h["campaign_counters"].get(campaign)
        if record is None:
            raise ValueError("Campaign totals unavailable; no inferred counts")
        config = poll_options.configuration(record, ("👍", "👎"))
        values = poll_options.counts(record, config)
        total = sum(values)
        lines = [
            "تقرير النشر والاستطلاعات",
            f"الحملة رقم {campaign}",
            "النتائج المشتركة لجميع رسائل الحملة",
            f"إجمالي الأصوات: {total}",
            f"المشاركون المسجلون: {len(record.get('voters', {}))}",
        ]
        for option, count in zip(config["options"], values):
            label = (option["text"] or option["emoji"])
            lines.append(
                f"{label}: {count} · {count / total:.1%}"
                if total
                else f"{label}: 0 · 0%"
            )
        messages = len(
            set(tuple(pair) for pair in self.h["campaign_messages"].get(campaign, []))
        )
        lines.extend(
            [
                f"رسائل الحملة المسجلة: {messages}",
                "المشاهدات والتفاعلات الأخرى: غير متاحة في البيانات الحالية.",
            ]
        )
        return lines

    async def callback(self, update, context):
        query = update.callback_query
        uid = query.from_user.id
        active = self.h.get("_ACTIVE_ADMIN_UI", {}).get(uid)
        if active and active != (query.message.chat_id, query.message.message_id):
            await query.answer("هذه الواجهة قديمة؛ استخدم أحدث قائمة.", show_alert=True)
            try:
                await query.edit_message_reply_markup(reply_markup=None)
            except Exception:
                pass
            return
        if query.message.chat_id != uid:
            await query.answer("التقارير في الخاص فقط", show_alert=True)
            return
        central, allowed = await self.scope(context.bot, uid)
        public_allowed = await self.publication_scope(context.bot, uid, central)
        if not public_allowed and not allowed:
            await query.answer("غير مصرح", show_alert=True)
            return
        await query.answer()
        parts = query.data.split(":")
        try:
            await self.control(
                query, context.bot, uid, central, allowed, public_allowed, parts
            )
        except Exception:
            await query.message.reply_text(
                "تعذر إتمام التقرير؛ لم يُعلن نجاح أو إرسال غير مؤكد."
            )

    async def control(self, query, bot, uid, central, allowed, public_allowed, parts):
        action = parts[1]
        if action == "home":
            await self.h["_panel_replace"](
                query, "التقارير والإحصائيات",
                reply_markup=self.home(central, bool(public_allowed), bool(allowed)),
            )
            return
        if action == "groups":
            kind, page = parts[2], max(0, int(parts[3]))
            destinations = public_allowed if kind == "pub" else allowed if kind == "admin" else []
            rows = [
                [
                    (
                        self.h["known_chats"][cid].get("title", str(cid))[:42],
                        f"report:{kind}:{cid}:0",
                    )
                ]
                for cid in destinations[page * 10 : page * 10 + 10]
            ]
            nav = []
            if page:
                nav.append(("◀", f"report:groups:{kind}:{page - 1}"))
            if (page + 1) * 10 < len(destinations):
                nav.append(("▶", f"report:groups:{kind}:{page + 1}"))
            rows.extend(([nav] if nav else []) + [[("رجوع", "report:home")]])
            await self.h["_panel_replace"](
                query, "اختر المجموعة", reply_markup=self.markup(rows)
            )
            return
        if action in ("pub", "admin", "csv", "preview"):
            cid = int(parts[2])
            permitted = public_allowed if action in ("pub", "preview") else allowed
            if cid not in permitted:
                return
            if action == "pub":
                page = max(0, int(parts[3]))
                campaigns = self.campaigns(cid)
                rows = [
                    [(f"الحملة {camp}", f"report:preview:{cid}:{camp}")]
                    for camp in campaigns[page * 10 : page * 10 + 10]
                ]
                if page:
                    rows.append([("◀", f"report:pub:{cid}:{page - 1}")])
                if (page + 1) * 10 < len(campaigns):
                    rows.append([("▶", f"report:pub:{cid}:{page + 1}")])
                rows.append([("رجوع", "report:home")])
                await self.h["_panel_replace"](
                    query, "نتائج النشر والاستطلاعات", reply_markup=self.markup(rows)
                )
                return
            if action in ("admin", "csv"):
                await self.h["protection"].console.export(query, bot, uid, scope={cid})
                return
            lines = self.public_lines(cid, int(parts[3]))
            token = secrets.token_hex(5)
            self.previews = {
                key: value
                for key, value in self.previews.items()
                if value["expires"] > time.monotonic()
            }
            self.previews[uid] = {
                "token": token,
                "lines": lines,
                "expires": time.monotonic() + 600,
                "selected": set(),
                "cid": cid,
            }
            controls = [[("PDF عربي — معاينة خاصة", f"report:pdf:{token}")]]
            controls.append([("نشر النتائج", f"report:targets:{token}:0")])
            controls.append([("رجوع", "report:home")])
            await self.h["_panel_replace"](
                query, "\n".join(lines), reply_markup=self.markup(controls)
            )
            return
        preview = self.previews.get(uid)
        if (
            not preview
            or preview["token"] != parts[2]
            or preview["expires"] <= time.monotonic()
        ):
            return
        if preview["cid"] not in public_allowed:
            return
        if action == "pdf":
            async with self.pdf_lock:
                raw = await asyncio.to_thread(pdf_bytes, preview["lines"])
            file = io.BytesIO(raw)
            file.name = "poll-report.pdf"
            await bot.send_document(
                chat_id=uid, document=file, filename=file.name,
                caption=OK_IDENTITY + "\nمعاينة تقرير النشر والاستطلاعات"
            )
        elif action in ("targets", "select"):
            page = max(0, int(parts[-1]))
            if action == "select":
                cid = int(parts[3])
                if cid not in public_allowed:
                    return
                selected = preview["selected"]
                selected.symmetric_difference_update({cid})
            rows = [
                [
                    (
                        ("✓ " if cid in preview["selected"] else "")
                        + self.h["known_chats"][cid].get("title", str(cid))[:35],
                        f"report:select:{preview['token']}:{cid}:{page}",
                    )
                ]
                for cid in public_allowed[page * 10 : page * 10 + 10]
            ]
            if page:
                rows.append([("◀", f"report:targets:{preview['token']}:{page - 1}")])
            if (page + 1) * 10 < len(public_allowed):
                rows.append([("▶", f"report:targets:{preview['token']}:{page + 1}")])
            rows.extend(
                [
                    [("نشر الرسالة المنسقة", f"report:send:{preview['token']}:text")],
                    [("نشر PDF", f"report:send:{preview['token']}:pdf")],
                    [("إلغاء", "report:home")],
                ]
            )
            await self.h["_panel_replace"](
                query,
                f"الوجهات المحددة: {len(preview['selected'])}",
                reply_markup=self.markup(rows),
            )
        elif action == "send" and not self.h["_release_locked"]():
            # Consume before first await: concurrent/old buttons cannot republish.
            self.previews.pop(uid, None)
            selected = sorted(preview["selected"] & set(public_allowed))
            if not selected:
                await query.message.reply_text("لم تحدد وجهة؛ لم يُنشر التقرير.")
                return
            raw = None
            if parts[3] == "pdf":
                async with self.pdf_lock:
                    raw = await asyncio.to_thread(pdf_bytes, preview["lines"])
            succeeded = failed = 0
            async with self.send_lock:
                for cid in selected:
                    if (
                        not await self.may_publish_to(bot, uid, cid, central)
                        or self.h["_release_locked"]()
                    ):
                        failed += len(selected) - succeeded - failed
                        break
                    try:
                        if raw is None:
                            await bot.send_message(
                                chat_id=cid, text="\n".join(preview["lines"])
                            )
                        else:
                            file = io.BytesIO(raw)
                            file.name = "poll-report.pdf"
                            await bot.send_document(chat_id=cid, document=file, filename=file.name, caption=OK_IDENTITY)
                        succeeded += 1
                    except self.h["RetryAfter"] as exc:
                        failed += 1
                        seconds = exc.retry_after
                        seconds = (
                            seconds.total_seconds()
                            if hasattr(seconds, "total_seconds")
                            else float(seconds)
                        )
                        await asyncio.sleep(max(0, seconds))
                    except Exception:
                        failed += 1  # An uncertain send is never retried automatically.
                    await asyncio.sleep(3.1)
            await query.message.reply_text(
                f"نشر مؤكد: {succeeded}؛ فشل أو غير مؤكد: {failed}."
            )


# Daily private group protection report. Reuses the existing PDF renderer
# dependency and the existing authenticated owner/delegate roles.
from datetime import datetime, timedelta, time as clock_time
from pathlib import Path
from zoneinfo import ZoneInfo

RIYADH = ZoneInfo("Asia/Riyadh")
DAILY_DETAIL_LIMIT = 30  # Lightweight midnight report; omitted counts are always disclosed.
DETAILED_DETAIL_LIMIT = 120  # Explicit per-day evidence report, bounded for small Render workers.


def _verified_execution_description(item):
    """Describe independently observed actions; never infer who deleted a missing message."""
    result = item.get("results") or {}
    failure = str(item.get("restriction_failure") or item.get("failure_reason") or "")
    member = item.get("target_member_status")
    if item.get("delete_confirmed_absent"):
        deletion = "المحتوى محذوف مسبقاً؛ منفذ الحذف غير موثق"
    elif result.get("delete") is True:
        deletion = "حذف المحتوى مثبت"
    elif (item.get("uncertain_operations") or {}).get("delete"):
        deletion = "تعذر التحقق من استجابة Telegram للحذف"
    elif failure in ("Forbidden", "insufficient_bot_rights", "administrator_required"):
        deletion = "لم يُحذف: صلاحيات البوت غير كافية"
    elif item.get("decision") == "safe" or item.get("corrected_decision") == "safe":
        deletion = "لا يُطلب حذف بموجب قرار السلامة"
    else:
        deletion = "لا توجد نتيجة حذف مسجلة"
    if result.get("restrict") is True:
        restriction = "القيد السابق قائم" if item.get("existing_restriction") else "تقييد الحساب مثبت"
    elif member == "left":
        restriction = "الحساب غادر المجموعة قبل التقييد"
    elif member == "kicked":
        restriction = "الحساب محظور مسبقاً"
    elif failure.startswith("bot_cannot_") or failure in ("Forbidden", "insufficient_bot_rights", "administrator_required"):
        restriction = "لم يُقيّد: صلاحيات البوت غير كافية"
    elif "lookup" in failure or "permissions" in failure or "status_unavailable" in failure:
        restriction = "لم يُقيّد: تعذر التحقق من عضوية الحساب أو صلاحياته"
    elif (item.get("uncertain_operations") or {}).get("restrict") or "timeout" in failure.lower():
        restriction = "نتيجة التقييد تحتاج تحقق اتصال Telegram"
    elif item.get("decision") == "safe" or item.get("corrected_decision") == "safe":
        restriction = "لا يُطلب تقييد بموجب قرار السلامة"
    else:
        restriction = "لا توجد نتيجة تقييد مسجلة"
    return "الحذف: " + deletion + " · الحساب: " + restriction


def _evidence_descriptor(sample, item):
    """Provenance, not fabricated copies of attachments or absent Telegram links."""
    parts = []
    attachments = sample.get("attachments") or ()
    if attachments:
        parts.append(f"مرفقات موثقة ببصمة: {len(attachments)} (الصور الأصلية غير مرفقة)")
    if sample.get("ocr_text"):
        parts.append("تم حفظ نص OCR")
    if sample.get("links"):
        parts.append(f"روابط مسجلة: {len(sample['links'])}")
    proof = item.get("proof")
    if isinstance(proof, str) and len(proof) >= 12:
        parts.append("بصمة الدليل: " + proof[:16])
    return " · ".join(parts) if parts else "لا توجد قرائن إضافية محفوظة مع النص"



def _daily_protection_day_data(protection, day, *, state=None, scope=None, detailed=False):
    """A reporting-only view: unique original messages and independently dated actions."""
    from collections import Counter, defaultdict
    from math import isfinite
    from group_protection import incident_pending, decision_explanation
    from protection_console import fully_processed, case_facts, case_stamp

    start = datetime.combine(day, clock_time.min, RIYADH).timestamp()
    end = datetime.combine(day + timedelta(days=1), clock_time.min, RIYADH).timestamp()
    def stamp(value):
        return value if type(value) in (int, float) and isfinite(value) and value > 0 else None
    def within(value):
        value = stamp(value)
        return value is not None and start <= value < end
    def version_time(item):
        values = [item.get(key) for key in ("at", "decided_at", "executed_at")]
        values += [change.get("at") for change in item.get("corrections", ()) if isinstance(change, dict)]
        return max((stamp(value) or 0 for value in values), default=0)

    state = state if state is not None else protection.state() or {}
    events = {event.get("incident_id"): event for event in state.get("events", []) if isinstance(event, dict)}
    originals = defaultdict(list)
    missing = Counter()
    for iid, item in state.get("incidents", {}).items():
        if not isinstance(item, dict):
            missing["identity"] += 1
            continue
        cid, mid = item.get("chat_id"), item.get("message_id")
        if scope is not None and (type(cid) is not int or cid not in scope):
            continue
        if item.get("record_excluded") or type(cid) is not int:
            continue
        if type(mid) is not int or mid <= 0:
            missing["identity"] += 1
            mid = 0
        if scope is None or cid in scope:
            originals[(cid, mid, iid if not mid else "")].append((iid, item))

    metrics = ("detected", "notified", "reviewed", "deleted", "paired", "new_restrictions", "pending", "incomplete")
    rows = defaultdict(lambda: dict.fromkeys(metrics, 0))
    lifetime = {"detected": 0, "paired": 0, "network_groups": 0}
    staff, staff_actions = Counter(), defaultdict(lambda: [0, 0, 0])
    restricted_accounts = set()
    details, processing = [], []
    review_known = completed_earlier = completed_unknown_detection = safe_excluded = 0
    for (cid, mid, _identity), versions in originals.items():
        _, item = max(versions, key=lambda row: (case_stamp(row[1]), str(row[0])))
        observed = [stamp(record.get("at")) for _, record in versions]
        at = min((value for value in observed if value is not None), default=None)
        if at is None:
            missing["detection_time"] += 1
        violation, accounted, awaiting = case_facts(item)
        complete = fully_processed(item) and not incident_pending(item)
        lifetime["detected"] += int(violation)
        lifetime["paired"] += accounted

        completions, action_times, notices, reviewers = [], defaultdict(list), [], set()
        review_signal = review_dated = False
        for iid, record in versions:
            actions = record.get("confirmed_action_at") or {}
            for operation in ("delete", "restrict"):
                value = stamp(actions.get(operation))
                if value is not None and record.get("results", {}).get(operation) is True:
                    action_times[operation].append(value)
            if fully_processed(record) and not incident_pending(record):
                deleted_at, restricted_at = stamp(actions.get("delete")), stamp(actions.get("restrict"))
                if deleted_at is not None and (restricted_at is not None or record.get("existing_restriction") is True):
                    completed = max(deleted_at, restricted_at or deleted_at)
                    if record.get("context_delete_results"):
                        # Context deletions have no individual timestamps in
                        # legacy records. Same-day lower/upper bounds prove
                        # the day, never an exact completion clock time.
                        upper = stamp(record.get("executed_at"))
                        if upper is not None and upper >= completed and datetime.fromtimestamp(completed, RIYADH).date() == datetime.fromtimestamp(upper, RIYADH).date():
                            completions.append((completed, False))
                    else:
                        completions.append((completed, True))
            accepted = stamp(record.get("notice_accepted_at"))
            if accepted is not None:
                notices.append(accepted)
            actor = record.get("actor_id")
            if type(actor) is int and actor > 0:
                review_dated |= stamp(record.get("decided_at")) is not None
                if within(record.get("decided_at")):
                    reviewers.add((actor, record.get("actor_name") or protection.actor_name(actor)))
            for change in record.get("corrections", ()):
                if isinstance(change, dict) and type(change.get("actor_id")) is int and change["actor_id"] > 0:
                    review_signal = True
                    review_dated |= stamp(change.get("at")) is not None
                    if within(change.get("at")):
                        reviewers.add((change["actor_id"], protection.actor_name(change["actor_id"])))
            review_signal |= bool(actor or record.get("notices") or not record.get("decision")
                                  or "sent" in events.get(iid, {}).get("notice_attempts", {}).values())
        # executed_at records the last attempt, not necessarily completion.
        completion = min(completions, default=None) if complete else None
        completed_at = completion[0] if completion else None
        if completed_at is not None and at is not None and completed_at < at:
            completed_at = None
        if complete and completed_at is None:
            missing["completion_time"] += 1
        detected, paired = violation and within(at), within(completed_at)
        new_case = within(at)
        notified, reviewed = any(within(value) for value in notices), bool(reviewers)
        review_known += int(notified or reviewed)
        if (new_case or paired) and review_signal and not (notices or review_dated):
            missing["review_time"] += 1
        result = item.get("results", {})
        deleted = result.get("delete") is True and not item.get("delete_confirmed_absent") and within(min(action_times["delete"], default=None))
        restricted = (result.get("restrict") is True and not item.get("existing_restriction")
                      and within(min(action_times["restrict"], default=None)))
        pending = new_case and awaiting
        incomplete = (item.get("decision") == "violation" and violation and not complete
                      and (new_case or reviewed or within(item.get("executed_at"))))
        flags = dict(detected=detected, notified=notified, reviewed=reviewed, deleted=deleted,
                     paired=paired, pending=pending, incomplete=incomplete)
        if any(flags.values()) or restricted:
            group = rows[cid]
            for key, value in flags.items():
                group[key] += int(bool(value))
            uid = item.get("user_id")
            if restricted and uid is not None and (cid, uid) not in restricted_accounts:
                restricted_accounts.add((cid, uid))
                group["new_restrictions"] += 1
            for actor, name in reviewers:
                staff[(cid, actor, name)] += 1
                for index, flag in enumerate((deleted, restricted, incomplete)):
                    staff_actions[(cid, actor, name)][index] += int(bool(flag))
        if not violation:
            safe_excluded += int(new_case)
            continue  # Safe or corrected messages are not violation evidence.
        if not new_case and not paired:
            continue  # An old pending case is not a detail of this day.
        sample = protection.incident_sample(item) or {}
        text = sample.get("text") or sample.get("analysis_text") or sample.get("ocr_text") or ""
        if not item.get("sample") and item.get("sample_ref"):
            if state.get("models", {}).get(item["sample_ref"], {}).get("source_fingerprint") != item.get("proof"):
                text = ""
        text = " ".join(str(text).split())
        category_key = str(item.get("category") or item.get("review_reason") or "")
        categories = {"sexual": "محتوى جنسي", "medical": "إعلانات وثائق طبية", "financial": "إعلان مالي مشبوه",
                      "unsolicited": "إعلان أو بلاغ", "fraud": "اشتباه احتيال", "job": "إعلان توظيف", "abuse": "إساءة"}
        category = next((label for key, label in categories.items() if key in category_key), category_key or "التصنيف غير متاح")
        decision = item.get("corrected_decision") or item.get("decision")
        decision_label = {"safe": "محتوى سليم", "violation": "مخالفة معتمدة"}.get(decision, "لم يُحسم القرار")
        status = "محتوى سليم" if decision == "safe" else "حذف وتقييد مؤكدان" if complete else "إجراء غير مكتمل" if incomplete else "بانتظار المراجعة" if pending else "تم الرصد"
        row = {"at": at, "cid": cid, "group": protection.group_title(cid), "message_id": mid,
               "user_id": item.get("user_id"), "sender": item.get("sender_name") or "غير متاح",
               "status": status, "decision": decision_label, "category": category,
               "actor": _report_actor(protection, item),
               "actor_id": item.get("execution_actor_id") or item.get("actor_id"),
               "notice": "إحالة مؤرخة مؤكدة" if notices else "توقيت الإحالة غير متاح",
               "text": (text[:(700 if detailed else 300)] + " [نص مختصر؛ الأصل محفوظ إن توافر]" if len(text) > (700 if detailed else 300) else text) or "النص الأصلي غير متاح في السجل",
               "reason": decision_explanation(item.get("review_reason") or ""),
               "execution": _verified_execution_description(item),
               "evidence": _evidence_descriptor(sample, item),
               "source_link": (protection.original_message_link(item)[0] if callable(getattr(protection, "original_message_link", None)) else None),
               "action_time": (protection.saudi_time(completed_at) if completion[1] else
                               "اكتمال مؤكد خلال " + datetime.fromtimestamp(completed_at, RIYADH).strftime("%Y-%m-%d") + "؛ الساعة غير موثقة") if completed_at is not None else "وقت اكتمال التنفيذ غير متاح",
               "completed_at": completed_at, "truncated": len(text) > (700 if detailed else 300),
               "section": "تفاصيل حالات يوم التقرير" if new_case else "حالات سابقة اكتملت معالجتها خلال اليوم" if at is not None else "معالجات بتاريخ رصد غير متاح"}
        if any(value is not True for value in item.get("context_delete_results", {}).values()):
            row["execution"] += " · حذف رسائل السياق غير مكتمل"
        if new_case:
            details.append(row)
        else:
            processing.append(row)
            completed_earlier += int(at is not None and at < start)
            completed_unknown_detection += int(at is None)

    backup = protection.h.get("TG_BACKUP_CHAT_ID")
    lifetime["network_groups"] = sum(cid != backup and cid in protection.armed and protection.mode(cid) == "ENFORCE"
                                     for cid in protection.console.groups() if scope is None or cid in scope)
    details.sort(key=lambda row: (row["at"] or 0, row["cid"], row["message_id"]))
    processing.sort(key=lambda row: (row["completed_at"], row["cid"], row["message_id"]))
    count, processing_count = len(details), len(processing)
    limit = DETAILED_DETAIL_LIMIT if detailed else DAILY_DETAIL_LIMIT
    shown_details, shown_processing = details[:limit], processing[:max(0, limit - len(details))]
    omitted = details[len(shown_details):] + processing[len(shown_processing):]
    summary = Counter((row["section"], row["group"], row["category"], row["status"]) for row in omitted)
    notes = []
    for key, label in (("identity", "سجلات بلا هوية رسالة صالحة لم يمكن إزالة تكرارها"),
                       ("detection_time", "حالات بلا وقت رصد موثوق؛ لا تُنسب إلى يوم للرصد"),
                       ("completion_time", "حالات مكتملة بلا وقت إتمام موثوق؛ بقيت في التراكمي دون إسناد يومي"),
                       ("review_time", "حالات يومية بلا توقيت إحالة أو مراجعة موثوق؛ حصيلة المراجعة جزئية")):
        if missing[key]:
            notes.append(f"{label}: {missing[key]}")
    return {"date": day.isoformat(), "report_scope": "day", "start": start, "end": end,
            "period": f"{day.isoformat()} من 00:00:00 إلى 23:59:59 بتوقيت Asia/Riyadh",
            "lifetime": lifetime, "totals": {key: sum(row[key] for row in rows.values()) for key in metrics},
            "review_known": review_known, "review_unknown": missing["review_time"],
            "safe_excluded": safe_excluded,
            "completed_earlier": completed_earlier, "completed_unknown_detection": completed_unknown_detection,
            "groups": [(cid, protection.group_title(cid), counts) for cid, counts in sorted(rows.items())],
            "staff": [(protection.group_title(cid), uid, name, count) for (cid, uid, name), count in staff.items()],
            "staff_execution": [(protection.group_title(cid), uid, name, count, *staff_actions[(cid, uid, name)]) for (cid, uid, name), count in staff.items()],
            "details": shown_details, "detail_count": count, "processing_details": shown_processing,
            "processing_count": processing_count, "omitted_count": len(omitted),
            "omitted_summary": [(section, group, category, status, count) for (section, group, category, status), count in sorted(summary.items())],
            "data_notes": notes, "report_mode": "detail" if detailed else "all"}


def daily_protection_data(protection, day, *, state=None, scope=None, detailed=False):
    if day is not None:
        return _daily_protection_day_data(protection, day, state=state, scope=scope, detailed=detailed)
    from collections import defaultdict
    from group_protection import incident_pending, decision_explanation
    start = datetime.combine(day, clock_time.min, RIYADH).timestamp() if day else float("-inf")
    end = start + 86400 if day else time.time()+1
    within = lambda stamp: isinstance(stamp, (int, float)) and start <= stamp < end
    state = state if state is not None else protection.state() or {}
    events = {e.get("incident_id"): e for e in state.get("events", []) if e.get("incident_id")}
    metrics = ("detected", "notified", "reviewed", "deleted", "paired", "new_restrictions", "pending", "incomplete")
    rows = defaultdict(lambda: dict.fromkeys(metrics, 0))
    staff = defaultdict(int)
    staff_execution = defaultdict(lambda: [0, 0, 0])
    details = []
    restricted_accounts = set()
    deleted_messages = set()
    paired_messages = set()
    for iid, item in state.get("incidents", {}).items():
        if not isinstance(item, dict) or item.get("record_excluded"):
            continue
        cid, mid, uid = item.get("chat_id"), item.get("message_id"), item.get("user_id")
        if cid is None:
            continue
        mid = mid or 0
        if scope is not None and cid not in scope:
            continue
        event = events.get(iid, {})
        result = item.get("results", {})
        at, decided, executed = item.get("at"), item.get("decided_at"), item.get("executed_at")
        action_at = item.get("confirmed_action_at", {})
        from protection_console import case_facts
        detected = within(at) and case_facts(item)[0]
        sent_at = item.get("notice_accepted_at")
        # Old records without acceptance time are estimated only from the
        # original event date, explicitly disclosed in the report.
        if not sent_at and "sent" in event.get("notice_attempts", {}).values():
            sent_at = event.get("at")
        notified = within(sent_at)
        reviewers = set()
        if item.get("actor_id") and item.get("decision") and within(decided):
            reviewers.add((item["actor_id"], item.get("actor_name") or protection.actor_name(item["actor_id"])))
        if item.get("execution_actor_id") and within(executed):
            reviewers.add((item["execution_actor_id"], item.get("execution_actor_name") or protection.actor_name(item["execution_actor_id"])))
        for correction in item.get("corrections", ()):
            if correction.get("actor_id") and within(correction.get("at")):
                actor = correction["actor_id"]
                reviewers.add((actor, protection.actor_name(actor)))
        reviewed = bool(reviewers)
        deleted = result.get("delete") is True and not item.get("delete_confirmed_absent") and within(action_at.get("delete", executed))
        existing = item.get("existing_restriction") is True or item.get("status") == "deleted_existing_restriction"
        restricted = result.get("restrict") is True and not existing and within(action_at.get("restrict", executed))
        from protection_console import fully_processed, case_facts, case_stamp
        paired = fully_processed(item) and within(max(action_at.get("delete", executed) or 0, action_at.get("restrict", executed) or 0))
        pending = bool(case_facts(item)[2]) and isinstance(at, (int, float)) and at < end
        incomplete = item.get("decision") == "violation" and item.get("corrected_decision") != "safe" and (within(decided) or within(executed)) and (
            result.get("delete") is not True or result.get("restrict") is not True
            or item.get("status") in ("action_incomplete", "action_uncertain"))
        if not any((detected, notified, reviewed, deleted, restricted, incomplete, pending)) and not any(within(t) for t in item.get("related_deletion_at", {}).values()):
            continue
        group = rows[cid]
        for key, value in (("detected", detected), ("notified", notified), ("reviewed", reviewed),
                           ("pending", pending), ("incomplete", incomplete)):
            group[key] += int(bool(value))
        if paired and (cid, str(mid)) not in paired_messages:
            group["paired"] += 1
            paired_messages.add((cid, str(mid)))
        if deleted and (cid, str(mid)) not in deleted_messages:
            group["deleted"] += 1
            deleted_messages.add((cid, str(mid)))
        for copy_mid, ok in item.get("related_deletions", {}).items():
            ident = (cid, str(copy_mid))
            if ok is True and within(item.get("related_deletion_at", {}).get(str(copy_mid), executed)) and ident not in deleted_messages:
                group["deleted"] += 1
                deleted_messages.add(ident)
        if restricted and uid and (cid, uid) not in restricted_accounts:
            restricted_accounts.add((cid, uid))
            group["new_restrictions"] += 1
        for actor, name in reviewers:
            staff[(cid, actor, name)] += 1
            action_counts = staff_execution[(cid, actor, name)]
            for index, flag in enumerate((deleted, restricted, incomplete)):
                action_counts[index] += int(bool(flag))
        sample = protection.incident_sample(item) or {}
        text = sample.get("text") or sample.get("analysis_text") or sample.get("ocr_text") or ""
        # If the actual incident content has been compacted, do not substitute
        # a merely similar model's text as evidence.
        if not item.get("sample") and item.get("sample_ref"):
            ref = state.get("models", {}).get(item["sample_ref"], {})
            if ref.get("source_fingerprint") != item.get("proof"):
                text = ""
        source = item.get("source") or {}
        text = " ".join(str(text).split())
        category_key = item.get("category") or item.get("review_reason") or ""
        categories = {"sexual":"محتوى جنسي","medical":"إعلانات وثائق طبية","financial":"إعلان مالي مشبوه",
                      "unsolicited":"إعلان أو بلاغ","fraud":"اشتباه احتيال"}
        category = next((name for key,name in categories.items() if key in category_key), "مخالفة / بلاغ")
        status = ("صُححت إلى سليمة" if item.get("corrected_decision") == "safe" else "حذف وقيد مؤكدان" if paired else "حذف مؤكد" if deleted else
                  "إجراء غير مكتمل" if incomplete else "قرار مشرف" if reviewed else
                  "بانتظار المراجعة" if pending else "تم الرصد")
        details.append({"at": at, "cid": cid, "group": protection.group_title(cid),
                        "message_id": mid, "user_id": uid, "sender": item.get("sender_name") or source.get("sender_name") or "غير متاح",
                        "status": status, "category":category, "actor": _report_actor(protection, item),
                        "actor_id": item.get("execution_actor_id") or item.get("actor_id"),
                        "notice": "مؤكد" if notified else "غير مؤكد خلال اليوم",
                        "text": text if text else "النص الأصلي غير متاح في السجل",
                        "reason": decision_explanation(item.get("review_reason") or item.get("free_ai_review", {}).get("reason")),
                        "execution": _verified_execution_description(item),
                        "evidence": _evidence_descriptor(source, item),
                        "action_time": protection.saudi_time(executed or decided) if executed or decided else "لم يُنفذ إجراء",
                        "truncated": False})
    totals = {key: sum(r[key] for r in rows.values()) for key in metrics}
    details.sort(key=lambda r: r["at"] or 0, reverse=True)
    return {"date": day.isoformat() if day else "ملخص شامل", "totals": totals,
            "period": "يوم كامل من 00:00 إلى 23:59 بتوقيت السعودية" if day else "من بداية السجل المحفوظ حتى وقت إعداد التقرير",
            "groups": [(cid, protection.group_title(cid), counts) for cid, counts in sorted(rows.items(), key=lambda x: str(x[0]))],
            "staff": [(protection.group_title(cid), uid, name, count) for (cid, uid, name), count in sorted(staff.items(), key=lambda x:-x[1])],
            "staff_execution": [(protection.group_title(cid), uid, name, count, *staff_execution[(cid, uid, name)]) for (cid, uid, name), count in sorted(staff.items(), key=lambda x:-x[1])],
            "details": details, "detail_count": len(details)}


def _pdf_user_uri(uid):
    try:
        uid = int(uid or 0)
    except (TypeError, ValueError):
        return None
    return f"tg://user?id={uid}" if uid > 0 else None


def _report_actor(protection, item):
    for id_key, name_key in (("execution_actor_id", "execution_actor_name"), ("actor_id", "actor_name")):
        uid = item.get(id_key)
        if uid is not None:
            if str(uid) in ("1543083749", "7300565709"):
                return protection.actor_name(int(uid))
            if str(uid) == "0":
                return "نظام الحماية الآلي"
            return item.get(name_key) or protection.actor_name(uid)
    return item.get("execution_actor_name") or item.get("actor_name") or "غير موثق في السجل"


def _pdf_role(uid):
    try:
        uid = int(uid or 0)
    except (TypeError, ValueError):
        return ""
    return {1543083749: "مالك النظام", 7300565709: "مدير النظام"}.get(uid, "مشرف تنفيذي" if uid > 0 else "")


def daily_protection_pdf(data):
    """Private, paginated Arabic PDF with local shaping and vector tables."""
    import pymupdf
    doc = pymupdf.open()
    logo = Path(__file__).with_name("nook.jpg")
    date = data["date"]
    import hashlib
    import json
    archive_ref = "OK-SEC-" + date.replace("-", "") + "-" + hashlib.sha256(
        json.dumps(data, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()[:12].upper()
    esc = lambda value: html.escape(str(value if value is not None else "غير متاح"))
    def rgb(val):
        return tuple(int(val[i:i+2],16)/255 for i in (0,2,4))
    navy, blue, ink = "0B2943", "0B4267", "153047"
    palette = {"light":("EAF4F9","0B4267"),"green":("DDF5E9","096246"),
               "amber":("FFF0D4","81510D"),"red":("FBE7E7","9C2929")}
    logo_xref = 0
    def rect(page, box, fill, line=None):
        page.draw_rect(pymupdf.Rect(*box), color=rgb(line) if line else None, fill=rgb(fill),width=0.6)
    def label(page, box, value, size=11, color=ink, bold=False, align="right"):
        text = esc(value).replace("\n","<br>")
        if bold: text="<b>"+text+"</b>"
        spare,scale=page.insert_htmlbox(pymupdf.Rect(*box),
             f'<div dir="rtl" style="text-align:{align};font-family:sans-serif;font-size:{size}px;color:#{color};line-height:1.3">{text}</div>', scale_low=0.7)
        if spare < 0:
            raise ValueError("daily PDF content overflow")
    issuer_name = str(data.get("issuer_name") or "غير متاح")[:70]
    issuer_role = str(data.get("issuer_role") or "إدارة النظام")[:40]
    def new(title, height=842):
        nonlocal logo_xref
        page=doc.new_page(width=595,height=height)
        rect(page,(0,0,595,96),navy)
        if logo.is_file():
            if logo_xref:
                page.insert_image(pymupdf.Rect(27,16,91,80),xref=logo_xref)
            else:
                pix=pymupdf.Pixmap(str(logo))
                while pix.width>260 or pix.height>260: pix.shrink(1)
                logo_xref=page.insert_image(pymupdf.Rect(27,16,91,80),pixmap=pix)
        label(page,(104,19,567,51),OK_IDENTITY,20,"FFFFFF",True)
        label(page,(104,47,567,67),f"التقرير الأمني الإحصائي  ·  {date}  ·  توقيت السعودية",11,"C9E5F4")
        label(page,(104,68,567,90),f"سري | المسؤول: {issuer_name} | {issuer_role}",10,"FFFFFF",True)
        label(page,(28,112,567,144),title,18,blue,True)
        page.draw_line(pymupdf.Point(28,height-36),pymupdf.Point(567,height-36),color=rgb("C2D5E1"))
        label(page,(28,height-31,567,height-7),f"سري · {issuer_name} | {issuer_role} · {archive_ref} · صفحة {len(doc)}",9,"597488")
        return page
    if data.get("period_cover"):
        page = new("ملخص التقرير الأمني للفترة المحددة")
        for i, line in enumerate(data["period_cover"][:20]):
            label(page, (28, 150+i*30, 567, 180+i*30), line, 11, ink)
        raw = doc.tobytes(garbage=4, deflate=True)
        doc.close()
        return checked_pdf(raw)
    m=data["totals"]
    daily = data.get("report_scope") == "day"
    supervisor_mode = bool(data.get("supervisor_mode"))
    if daily and not supervisor_mode:
        page = new("ملخص الأداء الأمني اليومي")
        historical = data["lifetime"]
        review = (str(data["review_known"]) + " موثقة" if data["review_known"] else "غير متاح") if data["review_unknown"] else data["review_known"]
        sections = [
            ("أ — إجمالي المنظومة منذ بدء التشغيل", 145, 174,
             [("المخالفات المرصودة", historical["detected"], "light"),
              ("المخالفات المعالجة أو المغلقة إدارياً", historical["paired"], "green"),
              ("المجموعات تحت الحماية الفعلية", historical["network_groups"], "light")]),
            ("ب — حصيلة اليوم السابق بتوقيت السعودية", 334, 365,
             [("المخالفات المرصودة خلال اليوم", m["detected"], "light"),
              ("اكتملت معالجتها خلال اليوم", m["paired"], "green"),
              ("احتاجت مراجعة المشرفين", review, "amber")]),
        ]
        for title, heading_y, cards_y, cards in sections:
            label(page,(28,heading_y,567,heading_y+25),title,13,blue,True)
            for i, (name, number, kind) in enumerate(cards):
                x, y = (302 if i % 2 == 0 else 28), cards_y + (i // 2) * 79
                bg, fg = palette[kind]
                rect(page,(x,y,x+265,y+70),bg,"CEDFE8")
                rect(page,(x+259,y,x+265,y+70),fg)
                label(page,(x+9,y+5,x+250,y+37),str(number),24,fg,True)
                label(page,(x+9,y+39,x+250,y+66),name,13,fg)
        detail_note = (f"حالات جديدة مسجلة: {data['detail_count']}" if data["detail_count"]
                       else "لم تُسجّل حالات جديدة في هذا اليوم.")
        detail_note += f" · حالات سابقة اكتملت: {data['completed_earlier']}"
        if data.get("safe_excluded"):
            detail_note += f" · رسائل سليمة مستبعدة من تفاصيل المخالفات: {data['safe_excluded']}"
        if data["completed_unknown_detection"]:
            detail_note += f" · معالجة بتاريخ رصد غير متاح: {data['completed_unknown_detection']}"
        if data["omitted_count"]:
            detail_note += f" · حالات معروضة بتلخيص مجمع: {data['omitted_count']}"
        label(page,(28,526,567,571),detail_note,12,blue,True)
        lines = ("الفترة: " + data["period"] + ". الرصد حسب أول وقت موثق، والمعالجة حسب أول اكتمال مؤكد للحذف والتقييد، كل رسالة مرة واحدة. "
                 "الإجمالي من السجل المتاح حتى إعداد التقرير وضمن النطاق المصرح؛ المراجعات من إحالة مؤرخة أو قرار بشري موثق. "
                 "نتائج التفاصيل تعكس أحدث سجل؛ المحتوى السليم مستبعد من أعداد المخالفات.")
        label(page,(28,574,567,664),lines,12,"465F72")
    elif supervisor_mode:
        # Executive supervisors receive evidence/case pages only. No network-wide
        # statistical summary, staff tables or nightly-management material.
        if not data.get("details"):
            page=new("تقرير المخالفات والقرائن")
            label(page,(28,170,567,225),"لا توجد مخالفات تفصيلية ضمن النطاق المصرح في السجل الحالي.",13,blue,True)
    else:
        cards=[("إجمالي المخالفات المرصودة",m["detected"],"light"),("أُحيلت بإشعار مؤكد",m["notified"],"light"),
           ("راجعها المشرفون",m["reviewed"],"light"),("رسائل حُذفت فعلاً",m["deleted"],"green"),
           ("إجمالي المخالفات المعالجة",m["paired"],"green"),("حسابات قُيّدت فعليًا",m["new_restrictions"],"green"),
           ("بانتظار المراجعة",m["pending"],"amber"),("إجراءات غير مكتملة",m["incomplete"],"red")]
        page=new("ملخص الأداء الأمني")
        for i,(name,n,kind) in enumerate(cards):
            x=302 if i%2==0 else 28
            y=155+(i//2)*79
            bg,fg=palette[kind]
            rect(page,(x,y,x+265,y+70),bg,"CEDFE8")
            rect(page,(x+259,y,x+265,y+70),fg)
            label(page,(x+9,y+5,x+250,y+37),str(n),24,fg,True)
            label(page,(x+9,y+39,x+250,y+66),name,13,fg)
        label(page,(28,480,567,530),f"المجموعات التي بها نشاط مسجل: {len(data['groups'])}  ·  الحالات التفصيلية: {data['detail_count']}",13,blue,True)
        lines=("الفترة: "+data.get("period", "يوم كامل بتوقيت السعودية")+". الحذف والقيد من نتائج مؤكدة فقط؛ الحسابات المقيدة سابقاً لا تُحسب كقيود جديدة. "
           "الإحالة تعني قبول إرسال الإشعار من تيليجرام، لا قراءة المشرف له. الأرقام من السجل المتاح، ولا تشمل رسائل لم يستقبلها البوت. توقيت بعض الإشعارات القديمة تقديري من السجل.")
        label(page,(28,534,567,654),lines,12,"465F72")
        rect(page,(28,675,567,755),"EAF4F9")
        label(page,(40,686,554,743),"للتعامل مع الحالات المعلقة، استخدم زر المراجعات أسفل ملف التقرير المرسل في تيليجرام.",13,blue,True)
    def table(title,headers,widths,body,per_page):
        for offset in range(0,max(1,len(body)),per_page):
            page=new(title)
            if not body:
                label(page,(28,157,567,200),"لا يوجد نشاط مسجل في هذه الفترة.",13)
                continue
            y=155
            for rownum,row in enumerate([headers]+body[offset:offset+per_page]):
                height=36 if rownum==0 else (42 if daily else 54)
                x=567
                for j,(val,width) in enumerate(zip(row,widths)):
                    left=x-width
                    rect(page,(left,y,x,y+height),blue if rownum==0 else ("EAF4F9" if rownum%2 else "FFFFFF"),"CEDFE8")
                    cell_color = "FFFFFF" if rownum==0 else (blue if title == "أعمال المشرفين" and j == 0 else ink)
                    label(page,(left+4,y+6,x-4,y+height-3),val,11,cell_color,rownum==0,"right" if j==0 else "center")
                    if rownum > 0 and title == "أعمال المشرفين" and j == 0:
                        uri = _pdf_user_uri(row[2] if len(row) > 2 else None)
                        if uri:
                            page.insert_link({"kind": pymupdf.LINK_URI, "from": pymupdf.Rect(left+4,y+4,x-4,y+height-3), "uri": uri})
                    x=left
                y+=height
    group_rows=[(name[:70],c["detected"],c["notified"],c["reviewed"],c["deleted"],c["new_restrictions"],c["pending"]) for cid,name,c in data["groups"]]
    if not supervisor_mode and (group_rows or not daily):
        table("إحصائيات المجموعات",["المجموعة","رصد","إحالة","مراجعة","حذف","قيد جديد","معلق"],[173,61,61,61,61,61,61],group_rows,14 if daily else 10)
    staff_rows=[((name + " | " + _pdf_role(uid))[:70],group[:70],uid,count, f"حذف {deleted}\nقيد {restricted}\nتعثر {failed}") for group,uid,name,count,deleted,restricted,failed in data.get("staff_execution", [])]
    if not supervisor_mode and (staff_rows or not daily):
        table("أعمال المشرفين",["المشرف","المجموعة","الحساب","حالات راجعها","نتائج التنفيذ"],[124,160,90,75,90],staff_rows,14 if daily else 10)
    if daily and not supervisor_mode and data.get("data_notes"):
        table("بيانات غير مكتملة — دون تقدير",["النقص في السجل"],[539],[(note,) for note in data["data_notes"]],10)
    if daily and data.get("omitted_summary"):
        body = [(group[:65] + "\n" + section, category, status, count) for section, group, category, status, count in data["omitted_summary"]]
        table(f"تلخيص {data['omitted_count']} حالة إضافية — مشمولة في الإجماليات",
              ["المجموعة والنطاق", "التصنيف", "النتيجة", "الحالات"],[210,120,145,64],body,14 if daily else 10)
    if daily:
        # Keep the original reporting window and include older incidents only
        # when their confirmed completion belongs to that window.
        compact = []
        for row in data["details"] + data.get("processing_details", []):
            stamp = row.get("at") if row["section"] == "تفاصيل حالات يوم التقرير" else row.get("completed_at")
            if not isinstance(stamp, (int, float)) or not data["start"] <= stamp < data["end"]:
                continue
            detected = datetime.fromtimestamp(row["at"], RIYADH).strftime("%d-%m %H:%M") if row.get("at") else "غير متاح"
            compact.append((row, detected))
        for offset in range(0, len(compact), 2):
            page = new("تفاصيل أحداث يوم التقرير")
            for index, (row, detected) in enumerate(compact[offset:offset+2]):
                y = 154 + index * 315
                status = row["status"]
                kind = "red" if "غير مكتمل" in status else "green" if "مؤكدان" in status else "amber"
                bg, fg = palette[kind]
                rect(page, (28,y,567,y+305), "FFFFFF", "CEDFE8")
                rect(page, (28,y,567,y+28), bg)
                label(page,(34,y+2,561,y+26),f"{status} · {row['group'][:55]} · {detected}",11,fg,True)
                actor_role = _pdf_role(row.get("actor_id"))
                label(page,(34,y+32,561,y+92),f"{row['category']} · القرار: {row['decision']}\nالمرسل: {row['sender'][:48]} · الحساب: {row['user_id']} · الرسالة: {row['message_id']}\nالمنفذ: {row['actor'][:40]}" + ((" | " + actor_role) if actor_role else "") + f" · وقت الإجراء: {row['action_time']}",10)
                sender_uri = _pdf_user_uri(row.get("user_id")); actor_uri = _pdf_user_uri(row.get("actor_id"))
                if sender_uri:
                    page.insert_link({"kind":pymupdf.LINK_URI,"from":pymupdf.Rect(300,y+48,560,y+68),"uri":sender_uri})
                if actor_uri:
                    page.insert_link({"kind":pymupdf.LINK_URI,"from":pymupdf.Rect(300,y+68,560,y+90),"uri":actor_uri})
                label(page,(34,y+95,561,y+141),row['execution'],10,blue,True)
                label(page,(34,y+144,561,y+189),f"السبب: {row['reason']}\nالقرائن: {row.get('evidence', 'غير متاحة')}",10)
                if row.get('source_link'):
                    label(page,(34,y+190,561,y+210),"↗ فتح رابط الرسالة الأصلية (قد لا يفتح بعد الحذف)",9,blue)
                    if str(row["source_link"]).startswith("https://t.me/"):
                        page.insert_link({"kind": pymupdf.LINK_URI, "from": pymupdf.Rect(34,y+190,561,y+210), "uri": row["source_link"]})
                label(page,(34,y+211,561,y+300),"نص الرسالة: " + row['text'],10)
    detail_page, next_y = None, 155
    section = None
    for row in ([] if daily else data["details"]):
        if daily and row["section"] != section:
            section, detail_page, next_y = row["section"], None, 155
        # Short cases share an A4 page. A long case gets one taller page;
        # content from an individual incident is never split across pages.
        block = max(285, 235+((len(row["text"])+54)//55)*18)
        if block>625:
            page=new("تفاصيل المخالفة", block+215)
            y=155
            detail_page=None
        else:
            if detail_page is None or next_y+block>790:
                detail_page=new(section if daily else "تفاصيل المخالفات")
                next_y=155
            page, y = detail_page, next_y
            next_y += block+16
        for i in (0,):
            stamp=datetime.fromtimestamp(row["at"],RIYADH).strftime("%d-%m %H:%M") if row["at"] else "غير متاح"
            status=row["status"]
            kind="green" if "مؤكد" in status else "red" if "غير مكتمل" in status else "amber"
            bg,fg=palette[kind]
            rect(page,(28,y,567,y+block),"FFFFFF","CEDFE8")
            rect(page,(28,y,567,y+35),bg)
            label(page,(36,y+6,559,y+32),f"{status} · {stamp} · {row['group'][:65]}",12,fg,True)
            classification = row['category'] + (" · القرار: " + row['decision'] if daily else "")
            actor_role = _pdf_role(row.get("actor_id"))
            label(page,(36,y+42,559,y+120),f"المرسل: {row['sender'][:70]} · الحساب: {row['user_id']} · الرسالة: {row['message_id']}\nالمنفذ: {row['actor'][:55]}" + ((" | " + actor_role) if actor_role else "") + f" · الإشعار: {row['notice']}\nالتصنيف: {classification}\nوقت الإجراء: {row.get('action_time', 'غير متاح')}",11)
            sender_uri = _pdf_user_uri(row.get("user_id")); actor_uri = _pdf_user_uri(row.get("actor_id"))
            if sender_uri:
                page.insert_link({"kind":pymupdf.LINK_URI,"from":pymupdf.Rect(300,y+42,559,y+62),"uri":sender_uri})
            if actor_uri:
                page.insert_link({"kind":pymupdf.LINK_URI,"from":pymupdf.Rect(300,y+62,559,y+84),"uri":actor_uri})
            label(page,(36,y+126,559,y+159),row.get("execution", "نتيجة التنفيذ غير متاحة"),11,blue,True)
            label(page,(36,y+170,559,y+block-15),"السبب: "+row.get("reason", "قرار المشرف")+"\n\nنص الرسالة:\n"+row["text"],12)
    doc.set_metadata({"title":OK_IDENTITY + f" | التقرير الأمني الإحصائي {date}","author":"OK", "subject": "Official archive | " + archive_ref, "keywords": archive_ref})
    raw=doc.tobytes(garbage=4,deflate=True)
    doc.close()
    return checked_pdf(raw)


class DailyProtectionReports:
    def __init__(self, host, protection):
        self.h, self.protection = host, protection
        self.lock = asyncio.Lock()

    def settings(self):
        cfg = self.h["global_settings"].setdefault("ok_daily_protection_reports", {})
        cfg.setdefault("owner_enabled", True)
        cfg.setdefault("assistants_enabled", True)
        cfg.setdefault("muted", [])
        cfg.setdefault("deliveries", {})
        return cfg

    def install(self, app):
        # Use daily midnight plus a bounded catch-up for a sleeping/free service.
        # First deployment does not unexpectedly mail yesterday's historical logs.
        if not self.h["_release_locked"]():
            self.settings().setdefault("first_day", (datetime.now(RIYADH).date()-timedelta(days=1)).isoformat())
            self.settings().setdefault("next_day", self.settings()["first_day"])
            self.h["save_state"](sync=True)
        jq = app.job_queue
        if not jq.get_jobs_by_name("ok_protection_daily_midnight"):
            jq.run_daily(self.run, time=clock_time(0,0,tzinfo=RIYADH), name="ok_protection_daily_midnight")
        if not jq.get_jobs_by_name("ok_protection_daily_catchup"):
            jq.run_repeating(
                self.run, interval=120, first=10, name="ok_protection_daily_catchup",
                job_kwargs={"misfire_grace_time": 20, "coalesce": True, "max_instances": 1},
            )

    async def eligible(self, bot, uid):
        if self.h["_is_bot_owner"](uid):
            return True
        return bool(await self.protection.console.central_scope(bot, uid))

    def recipient_enabled(self, uid, cfg):
        return str(uid) not in cfg.get("muted", []) and cfg.get("owner_enabled" if self.h["_is_bot_owner"](uid) else "assistants_enabled", True) is True

    async def run(self, context):
        if self.lock.locked() or self.h["_release_locked"]():
            return
        async with self.lock:
            try:
                await self.deliver(context.bot)
            except Exception as exc:
                self.h["logger"].warning("daily_protection_report_failed type=%s", type(exc).__name__)

    async def deliver(self, bot, now=None):
        now = now or datetime.now(RIYADH)
        day = now.astimezone(RIYADH).date() - timedelta(days=1)
        cfg = self.settings()
        cfg.setdefault("first_day", day.isoformat())
        # The existing catch-up worker may retry yesterday, never replay an
        # obsolete cursor's month of reports under a daily delivery label.
        date = day.isoformat()
        if day >= now.astimezone(RIYADH).date():
            return
        if date < cfg["first_day"]:
            return
        owners = {int(uid) for uid in self.h["BOT_OWNER_IDS"]}
        delivery=cfg["deliveries"].setdefault(date,{})
        # The comprehensive nightly report is restricted to the two system owners
        # registered in code. Executive supervisors use scoped evidence reports.
        candidates=[uid for uid in sorted(owners)
                    if self.recipient_enabled(uid,cfg) and str(uid) not in delivery and await self.eligible(bot,uid)]
        if not candidates:
            cfg["next_day"] = (day+timedelta(days=1)).isoformat()
            await self.protection.persist(bot, wait_remote=False)
            return
        recipients=candidates
        state = await self.protection.records.report_state(bot, incidents_only=True)
        reports = {}
        for uid in recipients:
            # Verify the active permission again immediately before transmission.
            if self.h["_release_locked"]() or not self.recipient_enabled(uid,cfg) or not await self.eligible(bot,uid):
                continue
            scope = await self.protection.console.central_scope(bot, uid)
            key = (uid, tuple(sorted(scope)))
            if key not in reports:
                data = daily_protection_data(self.protection, day, state=state, scope=scope)
                data["issuer_name"] = self.protection.actor_name(uid)
                data["issuer_role"] = _pdf_role(uid)
                reports[key] = await asyncio.to_thread(daily_protection_pdf, data)
            raw = reports[key]
            delivery[str(uid)]={"state":"claimed","at":time.time()}
            # Claim durably before send: no duplicate PDF after restart or uncertain API response.
            if not await self.protection.persist(bot):
                delivery.pop(str(uid),None)
                self.h["save_state"](sync=True)
                continue
            if (self.h["_release_locked"]() or not self.recipient_enabled(uid,cfg) or not await self.eligible(bot,uid)
                    or await self.protection.console.central_scope(bot, uid) != scope):
                delivery[str(uid)]={"state":"cancelled","at":time.time()}
                self.h["save_state"](sync=True)
                continue
            stream=io.BytesIO(raw)
            stream.name=f"OK_Protection_{date}.pdf"
            rows=[[("📋 المراجعات المعلقة","protect:daily_open")],
                  [("🔕 إيقاف تقاريري اليومية","protect:daily_mute")]]
            try:
                sent=await bot.send_document(chat_id=uid,document=stream,filename=stream.name,
                   caption=OK_IDENTITY + f"\nتقرير الحماية ليوم {date}\nبتوقيت السعودية | خاص بالإدارة",
                  reply_markup=self.protection.markup(rows))
                delivery[str(uid)]={"state":"sent","at":time.time(),"message_id":sent.message_id}
                stream.close()
            except Exception as exc:
                # Any uncertain send is never repeated automatically.
                delivery[str(uid)]={"state":"not_confirmed","at":time.time(),"error":type(exc).__name__}
                self.h["logger"].warning("daily_protection_delivery_unconfirmed recipient=%s type=%s",uid,type(exc).__name__)
            for old in sorted(cfg["deliveries"])[:-7]:
                cfg["deliveries"].pop(old,None)
            await self.protection.persist(bot,wait_remote=False)
        if all(str(uid) in delivery for uid in candidates):
            cfg["next_day"] = (day+timedelta(days=1)).isoformat()
            await self.protection.persist(bot, wait_remote=False)
