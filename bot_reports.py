"""Read-only projections and private report controls; never a backup/publish engine."""

import asyncio
import html
import io
import secrets
import time

import poll_options
from r9_security_log import log_suppressed_exception
from pdf_guard import run as run_pdf_work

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
            except Exception as _r9_exc:
                log_suppressed_exception('bot_reports.py.publication_scope:109', _r9_exc)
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
            except Exception as _r9_exc:
                log_suppressed_exception('bot_reports.py.callback:204', _r9_exc)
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
                raw = await run_pdf_work(pdf_bytes, preview["lines"])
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
                    raw = await run_pdf_work(pdf_bytes, preview["lines"])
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
DAILY_DETAIL_LIMIT = 30


def _report_disposition(item):
    closure = item.get("administrative_closure") or {}
    if (closure.get("kind") == "historical_verdict_only"
            and closure.get("phase") == "committed"
            and closure.get("remote_confirmed") is True
            and closure.get("verdict") in ("safe", "violation")):
        return closure["verdict"], closure
    return item.get("corrected_decision") or item.get("decision"), None


def _report_actor(protection, uid, stored=None):
    return (getattr(protection, "official_name", lambda _: "")(uid)
            or stored or protection.actor_name(uid))


def _daily_protection_day_data(protection, day, *, state=None, scope=None):
    """A reporting-only view: unique original messages and independently dated actions."""
    from collections import Counter, defaultdict
    from math import isfinite
    from group_protection import incident_pending, decision_explanation
    from protection_console import fully_processed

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
        values += [(item.get("administrative_closure") or {}).get("at")]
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
        if type(cid) is not int or type(mid) is not int or mid <= 0:
            missing["identity"] += 1
            continue
        if scope is None or cid in scope:
            originals[(cid, mid)].append((iid, item))

    metrics = ("detected", "notified", "reviewed", "deleted", "paired", "new_restrictions", "pending", "incomplete")
    rows = defaultdict(lambda: dict.fromkeys(metrics, 0))
    lifetime = {"detected": 0, "paired": 0, "network_groups": 0}
    staff, staff_actions = Counter(), defaultdict(lambda: [0, 0, 0])
    restricted_accounts = set()
    details, processing = [], []
    review_known = completed_earlier = completed_unknown_detection = 0
    for (cid, mid), versions in originals.items():
        _, item = max(versions, key=lambda row: (version_time(row[1]), str(row[0])))
        observed = [stamp(record.get("at")) for _, record in versions]
        at = min((value for value in observed if value is not None), default=None)
        if at is None:
            missing["detection_time"] += 1
        disposition, closure = _report_disposition(item)
        violation = disposition != "safe"
        complete = fully_processed(item) and not incident_pending(item)
        lifetime["detected"] += int(violation)
        lifetime["paired"] += int(complete)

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
                    reviewers.add((actor, _report_actor(protection, actor, record.get("actor_name"))))
            for change in record.get("corrections", ()):
                if isinstance(change, dict) and type(change.get("actor_id")) is int and change["actor_id"] > 0:
                    review_signal = True
                    review_dated |= stamp(change.get("at")) is not None
                    if within(change.get("at")):
                        reviewers.add((change["actor_id"], protection.actor_name(change["actor_id"])))
            _record_disposition, record_closure = _report_disposition(record)
            closure_actor = record_closure.get("actor_id") if record_closure else None
            if type(closure_actor) is int and closure_actor > 0:
                closure_at = record_closure.get("at")
                review_signal = True
                review_dated |= stamp(closure_at) is not None
                if within(closure_at):
                    reviewers.add((closure_actor, _report_actor(protection, closure_actor, record_closure.get("actor_name"))))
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
        pending = new_case and incident_pending(item)
        incomplete = (not closure and item.get("decision") == "violation" and violation and not complete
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
        decision = disposition
        decision_label = (('إغلاق تاريخي لمحتوى سليم' if decision == "safe" else 'مخالفة معتمدة إدارياً') if closure else
                          {"safe": 'محتوى سليم', "violation": 'مخالفة معتمدة'}.get(decision, 'لم يحسم القرار'))
        if closure:
            status = ('إغلاق إداري تاريخي: محتوى سليم' if decision == "safe" else 'اعتماد إداري تاريخي؛ لا يثبت حذفاً أو تقييداً')
        else:
            status = ('محتوى سليم' if decision == "safe" else 'حذف وتقييد مؤكدان' if complete else
                      'إجراء غير مكتمل' if incomplete else 'بانتظار المراجعة' if pending else 'تم الرصد')
        displayed_actor_id = (closure.get("actor_id") if closure else None) or item.get("execution_actor_id") or item.get("actor_id")
        displayed_actor_name = (closure.get("actor_name") if closure else None) or item.get("execution_actor_name") or item.get("actor_name")
        row = {"at": at, "cid": cid, "group": protection.group_title(cid), "message_id": mid,
               "user_id": item.get("user_id"), "sender": item.get("sender_name") or "غير متاح",
               "status": status, "decision": decision_label, "category": category,
               "actor": _report_actor(protection, displayed_actor_id, displayed_actor_name) if displayed_actor_id else "غير متاح",
               "notice": "إحالة مؤرخة مؤكدة" if notices else "توقيت الإحالة غير متاح",
               "text": (text[:120] + " [نص مختصر]" if len(text) > 120 else text) or "النص الأصلي غير متاح في السجل",
               "reason": decision_explanation(item.get("review_reason") or ""),
               "execution": "الحذف: " + ("مؤكد" if result.get("delete") is True and not item.get("delete_confirmed_absent") else "غير مؤكد")
                            + " · التقييد: " + ("مؤكد" if result.get("restrict") is True else "غير مؤكد"),
               "action_time": (protection.saudi_time(completed_at) if completion[1] else
                               "اكتمال مؤكد خلال " + datetime.fromtimestamp(completed_at, RIYADH).strftime("%Y-%m-%d") + "؛ الساعة غير موثقة") if completed_at is not None else "وقت اكتمال التنفيذ غير متاح",
               "completed_at": completed_at, "truncated": len(text) > 120,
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
    details.sort(key=lambda row: (row["at"], row["cid"], row["message_id"]))
    processing.sort(key=lambda row: (row["completed_at"], row["cid"], row["message_id"]))
    count, processing_count = len(details), len(processing)
    limit = max(0, DAILY_DETAIL_LIMIT)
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
            "completed_earlier": completed_earlier, "completed_unknown_detection": completed_unknown_detection,
            "groups": [(cid, protection.group_title(cid), counts) for cid, counts in sorted(rows.items())],
            "staff": [(protection.group_title(cid), uid, name, count) for (cid, uid, name), count in staff.items()],
            "staff_execution": [(protection.group_title(cid), uid, name, count, *staff_actions[(cid, uid, name)]) for (cid, uid, name), count in staff.items()],
            "details": shown_details, "detail_count": count, "processing_details": shown_processing,
            "processing_count": processing_count, "omitted_count": len(omitted),
            "omitted_summary": [(section, group, category, status, count) for (section, group, category, status), count in sorted(summary.items())],
            "data_notes": notes}


def daily_protection_data(protection, day, *, state=None, scope=None, start=None, end=None, include_details=True):
    if day is not None:
        return _daily_protection_day_data(protection, day, state=state, scope=scope)
    from collections import defaultdict
    from group_protection import incident_pending, decision_explanation
    start = float("-inf") if start is None else start
    end = time.time()+1 if end is None else end
    within = lambda stamp: isinstance(stamp, (int, float)) and start <= stamp < end
    state = state if state is not None else protection.state() or {}
    events = {e.get("incident_id"): e for e in state.get("events", []) if e.get("incident_id")}
    metrics = ("detected", "notified", "reviewed", "deleted", "paired", "new_restrictions", "pending", "incomplete")
    rows = defaultdict(lambda: dict.fromkeys(metrics, 0))
    staff = defaultdict(int)
    staff_execution = defaultdict(lambda: [0, 0, 0])
    details = []
    matching_cases = 0
    restricted_accounts = set()
    deleted_messages = set()
    paired_messages = set()
    for iid, item in state.get("incidents", {}).items():
        if not isinstance(item, dict):
            continue
        cid, mid, uid = item.get("chat_id"), item.get("message_id"), item.get("user_id")
        if cid is None or mid is None:
            continue
        if scope is not None and cid not in scope:
            continue
        event = events.get(iid, {})
        result = item.get("results", {})
        at, decided, executed = item.get("at"), item.get("decided_at"), item.get("executed_at")
        if within(at):
            matching_cases += 1
        action_at = item.get("confirmed_action_at", {})
        disposition, closure = _report_disposition(item)
        detected = within(at) and disposition != "safe"
        sent_at = item.get("notice_accepted_at")
        # Old records without acceptance time are estimated only from the
        # original event date, explicitly disclosed in the report.
        if not sent_at and "sent" in event.get("notice_attempts", {}).values():
            sent_at = event.get("at")
        notified = within(sent_at)
        reviewers = set()
        if item.get("actor_id") and item.get("decision") and within(decided):
            reviewers.add((item["actor_id"], _report_actor(protection, item["actor_id"], item.get("actor_name"))))
        if item.get("execution_actor_id") and within(executed):
            reviewers.add((item["execution_actor_id"], _report_actor(protection, item["execution_actor_id"], item.get("execution_actor_name"))))
        for correction in item.get("corrections", ()):
            if correction.get("actor_id") and within(correction.get("at")):
                actor = correction["actor_id"]
                reviewers.add((actor, protection.actor_name(actor)))
        closure_actor = closure.get("actor_id") if closure else None
        if type(closure_actor) is int and closure_actor > 0 and within(closure.get("at")):
            reviewers.add((closure_actor, _report_actor(protection, closure_actor, closure.get("actor_name"))))
        reviewed = bool(reviewers)
        deleted = result.get("delete") is True and not item.get("delete_confirmed_absent") and within(action_at.get("delete", executed))
        existing = item.get("existing_restriction") is True or item.get("status") == "deleted_existing_restriction"
        restricted = result.get("restrict") is True and not existing and within(action_at.get("restrict", executed))
        from protection_console import fully_processed
        paired = fully_processed(item) and within(max(action_at.get("delete", executed) or 0, action_at.get("restrict", executed) or 0))
        pending = incident_pending(item) and isinstance(at, (int, float)) and at < end
        incomplete = not closure and item.get("decision") == "violation" and item.get("corrected_decision") != "safe" and (within(decided) or within(executed)) and (
            result.get("delete") is not True or result.get("restrict") is not True
            or item.get("status") in ("action_incomplete", "action_uncertain"))
        if not within(at) and not any((detected, notified, reviewed, deleted, restricted, incomplete, pending)) and not any(within(t) for t in item.get("related_deletion_at", {}).values()):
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
        if not include_details or not within(at):
            continue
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
        if closure:
            status = ('إغلاق إداري تاريخي: محتوى سليم' if disposition == "safe" else 'اعتماد إداري تاريخي؛ لا يثبت حذفاً أو تقييداً')
        else:
            status = ('صُححت إلى سليمة' if disposition == "safe" and item.get("corrected_decision") == "safe" else
                      'حذف وقيد مؤكدان' if paired else 'حذف مؤكد' if deleted else
                      'إجراء غير مكتمل' if incomplete else 'قرار مشرف' if reviewed else
                      'بانتظار المراجعة' if pending else 'تم الرصد')
        displayed_actor_id = (closure.get("actor_id") if closure else None) or item.get("execution_actor_id") or item.get("actor_id")
        displayed_actor_name = (closure.get("actor_name") if closure else None) or item.get("execution_actor_name") or item.get("actor_name")
        details.append({"at": at, "cid": cid, "group": protection.group_title(cid),
                        "message_id": mid, "user_id": uid, "sender": item.get("sender_name") or source.get("sender_name") or "غير متاح",
                        "status": status, "category":category, "actor": _report_actor(protection, displayed_actor_id, displayed_actor_name) if displayed_actor_id else "النظام" if item.get("decision") else "لم يراجع",
                        "notice": "مؤكد" if notified else "غير مؤكد خلال اليوم",
                        "text": text if text else "النص الأصلي غير متاح في السجل",
                        "reason": decision_explanation(item.get("review_reason") or item.get("free_ai_review", {}).get("reason")),
                        "execution": "الحذف: "+("مؤكد" if result.get("delete") is True and not item.get("delete_confirmed_absent") else "غير مؤكد")+" · التقييد: "+("مؤكد" if result.get("restrict") is True else "غير مؤكد"),
                        "action_time": protection.saudi_time(executed or decided) if executed or decided else "لم يُنفذ إجراء",
                        "truncated": False})
    totals = {key: sum(r[key] for r in rows.values()) for key in metrics}
    details.sort(key=lambda r: r["at"] or 0, reverse=True)
    return {"date": datetime.fromtimestamp(end - 1, RIYADH).strftime("%Y-%m-%d"), "totals": totals,
            "period": (datetime.fromtimestamp(start, RIYADH).strftime("%Y-%m-%d %H:%M") if start != float("-inf") else "بداية السجل") + " — " + datetime.fromtimestamp(end, RIYADH).strftime("%Y-%m-%d %H:%M") + " بتوقيت السعودية",
            "groups": [(cid, protection.group_title(cid), counts) for cid, counts in sorted(rows.items(), key=lambda x: str(x[0]))],
            "staff": [(protection.group_title(cid), uid, name, count) for (cid, uid, name), count in sorted(staff.items(), key=lambda x:-x[1])],
            "staff_execution": [(protection.group_title(cid), uid, name, count, *staff_execution[(cid, uid, name)]) for (cid, uid, name), count in sorted(staff.items(), key=lambda x:-x[1])],
            "details": details, "detail_count": matching_cases}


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
            spare, scale = page.insert_htmlbox(pymupdf.Rect(*box),
                f'<div dir="rtl" style="text-align:{align};font-family:sans-serif;font-size:{size}px;color:#{color};line-height:1.15">{text}</div>', scale_low=0.45)
        if spare < 0:
            raise ValueError("daily PDF content overflow")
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
        label(page,(104,53,567,83),f"{data.get('report_type_label', 'التقرير الأمني الإحصائي')}  ·  {date}  ·  توقيت السعودية",12,"C9E5F4")
        label(page,(28,112,567,144),title,18,blue,True)
        page.draw_line(pymupdf.Point(28,height-36),pymupdf.Point(567,height-36),color=rgb("C2D5E1"))
        recipient = data.get("report_recipient")
        if recipient:
            footer = (f"المستلم: {recipient} · الصفة: {data.get('report_recipient_role', 'غير محددة')} · "
                      f"وقت الإعداد: {data.get('report_generated_at', 'غير متاح')}\n")
            footer += f"أرشيف رسمي · {archive_ref} · سري — للاستخدام الإداري فقط · صفحة {len(doc)}"
            label(page,(28,height-31,567,height-7),footer,8,"597488")
        else:
            label(page,(28,height-31,567,height-7),
                  f"أرشيف رسمي · {archive_ref} · سري — للاستخدام الإداري فقط · صفحة {len(doc)}",10,"597488")
        return page
    m=data["totals"]
    daily = data.get("report_scope") == "day"
    if daily:
        page = new("ملخص الأداء الأمني اليومي")
        historical = data["lifetime"]
        review = (str(data["review_known"]) + " موثقة" if data["review_known"] else "غير متاح") if data["review_unknown"] else data["review_known"]
        sections = [
            ("أ — إجمالي المنظومة منذ بدء التشغيل", 145, 174,
             [("المخالفات المرصودة", historical["detected"], "light"),
              ("المخالفات المكتملة المعالجة", historical["paired"], "green"),
              ("المجموعات تحت الحماية الفعلية", historical["network_groups"], "light")]),
            ("ب — حصيلة آخر 24 ساعة (يوم التقرير)", 334, 365,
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
        if data["completed_unknown_detection"]:
            detail_note += f" · معالجة بتاريخ رصد غير متاح: {data['completed_unknown_detection']}"
        if data["omitted_count"]:
            detail_note += f" · حالات معروضة بتلخيص مجمع: {data['omitted_count']}"
        label(page,(28,526,567,571),detail_note,12,blue,True)
        lines = ("الفترة: " + data["period"] + ". الرصد حسب أول وقت موثق، والمعالجة حسب أول اكتمال مؤكد للحذف والتقييد، كل رسالة مرة واحدة. "
                 "الإجمالي من السجل المتاح حتى إعداد التقرير وضمن النطاق المصرح؛ المراجعات من إحالة مؤرخة أو قرار بشري موثق. "
                 "نتائج التفاصيل تعكس أحدث سجل؛ المحتوى السليم مستبعد من أعداد المخالفات.")
        label(page,(28,574,567,664),lines,12,"465F72")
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
                labels=[]
                for j,(val,width) in enumerate(zip(row,widths)):
                    left=x-width
                    rect(page,(left,y,x,y+height),blue if rownum==0 else ("EAF4F9" if rownum%2 else "FFFFFF"),"CEDFE8")
                    text=esc(val).replace("\n","<br>")
                    if rownum==0:
                        text="<b>"+text+"</b>"
                    color="FFFFFF" if rownum==0 else ink
                    align="right" if j==0 else "center"
                    labels.append(
                        f'<td style="width:{width-8}px;padding:6px 4px 3px;vertical-align:top">'
                        f'<div dir="rtl" style="text-align:{align};font-family:sans-serif;font-size:11px;color:#{color};line-height:1.3">{text}</div></td>'
                    )
                    x=left
                markup=(
                    f'<table dir="rtl" style="border-collapse:collapse;table-layout:fixed;width:{sum(widths)}px;margin:0;padding:0">'
                    f'<tr>{"".join(reversed(labels))}</tr></table>'
                )
                spare,scale=page.insert_htmlbox(
                    pymupdf.Rect(28,y,567,y+height),markup,scale_low=0.7
                )
                if spare<0:
                    spare, scale = page.insert_htmlbox(
                        pymupdf.Rect(28,y,567,y+height),markup,scale_low=0.45
                    )
                if spare<0:
                    raise ValueError(f"daily PDF table row overflow: {spare:.2f}px at scale {scale:.3f}")
                y+=height
    group_rows=[(name[:70],c["detected"],c["notified"],c["reviewed"],c["deleted"],c["new_restrictions"],c["pending"]) for cid,name,c in data["groups"]]
    if group_rows or not daily:
        table("إحصائيات المجموعات",["المجموعة","رصد","إحالة","مراجعة","حذف","قيد جديد","معلق"],[173,61,61,61,61,61,61],group_rows,14 if daily else 10)
    staff_rows=[(name[:70],group[:70],uid,count, f"حذف {deleted}\nقيد {restricted}\nتعثر {failed}") for group,uid,name,count,deleted,restricted,failed in data.get("staff_execution", [])]
    if staff_rows or not daily:
        table("أعمال المشرفين",["المشرف","المجموعة","الحساب","حالات راجعها","نتائج التنفيذ"],[124,160,90,75,90],staff_rows,14 if daily else 10)
    if daily and data.get("data_notes"):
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
        for offset in range(0, len(compact), 4):
            page = new("تفاصيل أحداث يوم التقرير")
            for index, (row, detected) in enumerate(compact[offset:offset+4]):
                y = 155 + index * 158
                status = row["status"]
                kind = "red" if "غير مكتمل" in status else "green" if "مؤكدان" in status else "amber"
                bg, fg = palette[kind]
                rect(page, (28,y,567,y+150), "FFFFFF", "CEDFE8")
                rect(page, (28,y,567,y+27), bg)
                label(page,(34,y+2,561,y+25),f"{status} · {row['group'][:65]} · الرصد: {detected}",11,fg,True)
                label(page,(34,y+29,561,y+65),f"{row['section']} · {row['category']} · {row['decision']}\nالمرسل: {row['sender'][:55]} · الحساب: {row['user_id']} · الرسالة: {row['message_id']}",10)
                label(page,(34,y+65,561,y+102),f"{row['execution']} · المنفذ: {row['actor'][:55]}\nوقت الإجراء: {row['action_time']}",10,blue)
                label(page,(34,y+103,561,y+148),f"السبب: {row['reason']}\nالنص: {row['text']}",10)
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
            label(page,(36,y+42,559,y+120),f"المرسل: {row['sender'][:70]} · الحساب: {row['user_id']} · الرسالة: {row['message_id']}\nالمنفذ: {row['actor'][:70]} · الإشعار: {row['notice']}\nالتصنيف: {classification}\nوقت الإجراء: {row.get('action_time', 'غير متاح')}",11)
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

    async def install(self, app):
        # Use daily midnight plus a bounded catch-up for a sleeping/free service.
        # First deployment does not unexpectedly mail yesterday's historical logs.
        if not self.h["_release_locked"]():
            self.settings().setdefault("first_day", (datetime.now(RIYADH).date()-timedelta(days=1)).isoformat())
            self.settings().setdefault("next_day", self.settings()["first_day"])
            # Older releases retained only seven delivery days, so absence of
            # an older claim cannot prove that a report was never sent.
            self.settings().setdefault("recovery_safe_from", (datetime.now(RIYADH).date()-timedelta(days=1)).isoformat())
            await self.h["save_state_async"]()
        jq = app.job_queue
        if not jq.get_jobs_by_name("ok_protection_daily_midnight"):
            jq.run_daily(self.run, time=clock_time(0,0,tzinfo=RIYADH), name="ok_protection_daily_midnight",
                         job_kwargs={"coalesce": True, "max_instances": 2, "misfire_grace_time": 300})
        if not jq.get_jobs_by_name("ok_protection_daily_catchup"):
            jq.run_repeating(self.run, interval=300, first=10, name="ok_protection_daily_catchup",
                             job_kwargs={"coalesce": True, "max_instances": 2, "misfire_grace_time": 300})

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
        yesterday = now.astimezone(RIYADH).date() - timedelta(days=1)
        cfg = self.settings()
        cfg.setdefault("first_day", yesterday.isoformat())
        cfg.setdefault("recovery_safe_from", yesterday.isoformat())
        try:
            from datetime import date as calendar_date
            day = max(calendar_date.fromisoformat(cfg.get("next_day", cfg["first_day"])),
                      calendar_date.fromisoformat(cfg["first_day"]))
            safe_from = calendar_date.fromisoformat(cfg["recovery_safe_from"])
        except (ValueError, TypeError):
            self.h["logger"].warning("daily_protection_invalid_cursor")
            return
        if day < safe_from:
            self.h["logger"].warning("daily_protection_recovery_skipped_unverifiable from=%s to=%s", day, safe_from)
            day = safe_from
            cfg["next_day"] = day.isoformat()
            if not await self.protection.persist(bot):
                return
        if day > yesterday:
            return
        # At most one missed day per tick; claims prevent uncertain resends.
        date = day.isoformat()
        if day >= now.astimezone(RIYADH).date():
            return
        if date < cfg["first_day"]:
            return
        owners = {int(uid) for uid in self.h["BOT_OWNER_IDS"]}
        delegates = {int(uid) for uid, grant in self.h["_admin_delegates"]().items()
                     if str(uid).isdigit() and isinstance(grant,dict) and grant.get("active") is True}
        delivery=cfg["deliveries"].setdefault(date,{})
        candidates=[uid for uid in sorted(owners|delegates)
                    if self.recipient_enabled(uid,cfg) and
                    (str(uid) not in delivery or delivery[str(uid)].get("state") == "cancelled") and
                    await self.eligible(bot,uid)]
        if not candidates:
            cfg["next_day"] = (day+timedelta(days=1)).isoformat()
            await self.protection.persist(bot, wait_remote=False)
            return
        recipients=candidates
        for uid in recipients:
            # Verify the active permission again immediately before transmission.
            if self.h["_release_locked"]() or not self.recipient_enabled(uid,cfg) or not await self.eligible(bot,uid):
                continue
            scope = await self.protection.console.central_scope(bot, uid)
            if not scope:
                self.h["logger"].warning("daily_protection_report_no_scope recipient=%s date=%s", uid, date)
                continue
            console = self.protection.console
            if console.report_lock.locked() or console.report_busy:
                self.h["logger"].info("daily_protection_report_deferred reason=worker_busy date=%s", date)
                return
            try:
                from report_process import render
                pdf_started = time.perf_counter()
                async with console.report_lock:
                    payload = await console.report_payload(bot, uid, scope, day=day, kind="daily")
                    result = await render(payload)
                pdfs = result.get("pdfs", [])
                if len(pdfs) != 1 or not isinstance(pdfs[0], bytes) or not pdfs[0].startswith(b"%PDF-") or result.get("pages", 0) < 1:
                    raise ValueError("invalid daily report response")
                raw = pdfs[0]
                self.h["logger"].info("daily_protection_report stage=pdf recipient=%s groups=%s bytes=%s pages=%s data_ms=%.1f pdf_ms=%.1f duration_ms=%.1f",
                    uid, len(scope), len(raw), result["pages"], result["data_ms"], result["pdf_ms"], (time.perf_counter()-pdf_started)*1000)
            except Exception as exc:
                self.h["logger"].warning("daily_protection_report_build_failed recipient=%s date=%s error=%s", uid, date, type(exc).__name__)
                continue
            delivery[str(uid)]={"state":"claimed","at":time.time()}
            # Claim durably before send: no duplicate PDF after restart or uncertain API response.
            if not await self.protection.persist(bot):
                delivery.pop(str(uid),None)
                await self.h["save_state_async"]()
                continue
            if (self.h["_release_locked"]() or not self.recipient_enabled(uid,cfg) or not await self.eligible(bot,uid)
                    or await self.protection.console.central_scope(bot, uid) != scope):
                delivery[str(uid)]={"state":"cancelled","at":time.time()}
                await self.h["save_state_async"]()
                continue
            stream=io.BytesIO(raw)
            stream.name=f"OK_Protection_{date}.pdf"
            rows=[[("📋 المراجعات المعلقة","protect:daily_open")],
                  [("🔕 إيقاف تقاريري اليومية","protect:daily_mute")]]
            try:
                sent=await asyncio.wait_for(bot.send_document(chat_id=uid,document=stream,filename=stream.name,
                   caption=OK_IDENTITY + f"\nتقرير الحماية ليوم {date}\nبتوقيت السعودية | سري — ليس للنشر",
                  reply_markup=self.protection.markup(rows), protect_content=True), timeout=45)
                delivery[str(uid)]={"state":"sent","at":time.time(),"message_id":sent.message_id}
                self.h["logger"].info("daily_protection_delivery_confirmed recipient=%s date=%s", uid, date)
            except Exception as exc:
                # Any uncertain send is never repeated automatically.
                delivery[str(uid)]={"state":"not_confirmed","at":time.time(),"error":type(exc).__name__}
                self.h["logger"].warning("daily_protection_delivery_unconfirmed recipient=%s type=%s",uid,type(exc).__name__)
            await self.protection.persist(bot,wait_remote=False)
        if all(delivery.get(str(uid), {}).get("state") in ("sent", "not_confirmed", "claimed") for uid in candidates):
            cfg["next_day"] = (day+timedelta(days=1)).isoformat()
            await self.protection.persist(bot, wait_remote=False)
